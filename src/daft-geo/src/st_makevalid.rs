use common_error::DaftResult;
use daft_core::prelude::{DataType, Field, Schema};
use daft_core::series::Series;
use daft_dsl::{
    ExprRef,
    functions::{FunctionArgs, ScalarUDF, scalar::ScalarFn},
};
use geo::{Geometry, LineString, MakeValid, MultiPolygon, Polygon};
use serde::{Deserialize, Serialize};

use crate::overlay::areal_geometry;
use crate::utils::{unary_geom_to_geom, validate_geometry_field};

/// Repair an invalid geometry.
///
/// The pure-Rust `geo` crate only implements `MakeValid` for `Polygon` and
/// `MultiPolygon` (it repairs self-intersections, bowties, etc. and returns a
/// `MultiPolygon`). Unlike PostGIS/GEOS, it cannot repair other geometry types,
/// so non-polygonal inputs are passed through unchanged — a valid Point or
/// LineString is already valid. Returns `None` (null) when the repair fails.
///
/// Valid polygonal input is returned unchanged, matching PostGIS. A
/// single-part repair is a `Polygon`, otherwise a `MultiPolygon`.
///
/// Needs `geo` with georust/geo#1640 fixed: 0.33.1 snaps within an absolute
/// `1e-4` units (about 10 m in degrees) and empties small polygons.
///
/// Wrapped in `catch_unwind` for defensive robustness, matching the overlay/
/// convex-hull ops, since geometric repair can panic on degenerate input.
fn apply_makevalid(g: &Geometry) -> Option<Geometry> {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let (input, repaired) = match g {
            Geometry::Polygon(p) if proven_valid(std::slice::from_ref(p)) => {
                return Some(g.clone());
            }
            Geometry::MultiPolygon(mp) if proven_valid(&mp.0) => return Some(g.clone()),
            Geometry::Polygon(p) => (std::slice::from_ref(p), p.make_valid().ok()?),
            Geometry::MultiPolygon(mp) => (mp.0.as_slice(), mp.make_valid().ok()?),
            other => return Some(other.clone()),
        };
        Some(if is_unchanged(input, &repaired) {
            g.clone()
        } else {
            // The repair computes new vertices (where rings cross) in plain
            // f64; recompute them as GEOS does so results hash identically.
            areal_geometry(crate::overlay::snap_to_input(g, repaired))
        })
    }));
    result.ok().flatten()
}

/// True when the repair consists of exactly the input's rings (same vertex
/// cycles, up to start vertex and direction) — i.e. the input was already
/// valid, so it is returned untouched (PostGIS semantics).
///
/// This replaces an `is_valid()` pre-check, which is super-linear (~100x the
/// repair itself on an 8000-vertex polygon) and so dominated the common
/// valid-input case. The repair keeps input vertices bit-exact (its snap
/// radius is far below the spacing of distinct vertices), so a valid polygon's
/// rings compare equal. When they differ, the
/// repaired geometry is returned, which is correct either way. Zero-area rings
/// are dropped by the repair, so they never compare equal.
fn is_unchanged(input: &[Polygon], repaired: &MultiPolygon) -> bool {
    input.len() == repaired.0.len() && polygons_key(input) == polygons_key(&repaired.0)
}

/// Segment-pair candidates the validity screen may visit per segment.
const SCREEN_PAIRS_PER_SEGMENT: usize = 32;
/// Ring vertices its point-in-polygon tests may visit per input vertex.
const SCREEN_PIP_PER_VERTEX: usize = 64;

/// True only when `polys` is certainly OGC-valid, decided in ~O(n log n).
///
/// The repair (a constrained Delaunay triangulation) took ~20 s on a valid
/// 100k-vertex raster-traced polygon, and geo's `is_valid()` is super-linear
/// on some shapes, so neither suits the common already-valid input. The
/// condition here is stricter than OGC, so `true` is sound; `false` only means
/// "not proven", and the caller repairs as before:
/// - every ring is closed, with >= 4 positions once repeated consecutive
///   points (valid in OGC) are dropped, finite coordinates and non-zero area;
/// - no two segments of any rings meet, except consecutive segments of one
///   ring at their shared vertex, so no ring self-intersects and no two rings
///   touch (OGC allows touching at a point; such input is left to the repair);
/// - each hole lies inside its shell and outside the polygon's other holes;
/// - no polygon lies inside another (one inside another's hole is fine).
///
/// With no touching rings these imply a connected interior. The screen gives
/// up once its work exceeds a fixed multiple of the input size, so a
/// pathological input (dense, overlapping segment boxes) costs only a bounded
/// prefix before the repair runs.
fn proven_valid(polys: &[Polygon]) -> bool {
    use geo::{
        BoundingRect, CoordinatePosition, Line, Rect,
        coordinate_position::CoordPos,
        line_intersection::{LineIntersection, line_intersection},
    };
    use rstar::{
        AABB, RTree,
        primitives::{GeomWithData, Rectangle},
    };

    type BoxTree = RTree<GeomWithData<Rectangle<[f64; 2]>, usize>>;
    let rect = |r: Rect| Rectangle::from_corners([r.min().x, r.min().y], [r.max().x, r.max().y]);
    let at = |c: geo::Coord| AABB::from_point([c.x, c.y]);

    struct Seg {
        line: Line,
        ring: usize,
        idx: usize,
        /// Segments in the ring.
        n: usize,
    }

    let rings: Vec<&LineString> = polys
        .iter()
        .flat_map(|p| std::iter::once(p.exterior()).chain(p.interiors()))
        .collect();
    if rings.is_empty() {
        return false;
    }
    // Repeated consecutive points are valid (OGC, GEOS); they only add
    // zero-length segments, which are dropped here.
    let rings: Vec<Vec<geo::Coord>> = rings
        .iter()
        .map(|r| {
            let mut c = r.0.clone();
            c.dedup();
            c
        })
        .collect();
    let mut n_coords = 0;
    for c in &rings {
        if c.len() < 4
            || c.first() != c.last()
            || c.iter().any(|p| !p.x.is_finite() || !p.y.is_finite())
        {
            return false;
        }
        // Shoelace relative to the first vertex, so lon/lat magnitudes do not
        // swamp a small ring's area in rounding.
        let o = c[0];
        let twice: f64 = c
            .windows(2)
            .map(|w| (w[0].x - o.x) * (w[1].y - o.y) - (w[1].x - o.x) * (w[0].y - o.y))
            .sum();
        if twice == 0.0 || !twice.is_finite() {
            return false;
        }
        n_coords += c.len();
    }

    let mut segs = Vec::with_capacity(n_coords);
    for (ring, c) in rings.iter().enumerate() {
        let n = c.len() - 1;
        segs.extend(c.windows(2).enumerate().map(|(idx, w)| Seg {
            line: Line::new(w[0], w[1]),
            ring,
            idx,
            n,
        }));
    }
    let tree: BoxTree = RTree::bulk_load(
        segs.iter()
            .enumerate()
            .map(|(i, s)| GeomWithData::new(rect(s.line.bounding_rect()), i))
            .collect(),
    );
    let mut budget = SCREEN_PAIRS_PER_SEGMENT * segs.len();
    for (i, s) in segs.iter().enumerate() {
        let b = s.line.bounding_rect();
        let env = AABB::from_corners([b.min().x, b.min().y], [b.max().x, b.max().y]);
        for cand in tree.locate_in_envelope_intersecting(env) {
            if budget == 0 {
                return false;
            }
            budget -= 1;
            let j = cand.data;
            if j <= i {
                continue;
            }
            let t = &segs[j];
            let Some(x) = line_intersection(s.line, t.line) else {
                continue;
            };
            let shared = if s.ring != t.ring {
                None
            } else if t.idx == s.idx + 1 {
                Some(s.line.end)
            } else if s.idx == 0 && t.idx == s.n - 1 {
                Some(s.line.start)
            } else {
                None
            };
            match (shared, x) {
                (Some(v), LineIntersection::SinglePoint { intersection, .. })
                    if intersection == v => {}
                _ => return false,
            }
        }
    }

    // No ring meets another, so a ring is wholly inside or outside any other
    // ring and one vertex decides which; none lies on another's boundary.
    let mut work = SCREEN_PIP_PER_VERTEX * n_coords;
    let mut charge = |n: usize| {
        let ok = work >= n;
        work = work.saturating_sub(n);
        ok
    };
    for p in polys {
        if p.interiors().is_empty() {
            continue;
        }
        let shell = Polygon::new(p.exterior().clone(), vec![]);
        let holes: Vec<Polygon> = p
            .interiors()
            .iter()
            .map(|h| Polygon::new(h.clone(), vec![]))
            .collect();
        let htree: BoxTree = RTree::bulk_load(
            holes
                .iter()
                .enumerate()
                .filter_map(|(i, h)| h.bounding_rect().map(|b| GeomWithData::new(rect(b), i)))
                .collect(),
        );
        for (i, h) in p.interiors().iter().enumerate() {
            let v = h.0[0];
            if !charge(p.exterior().0.len()) || shell.coordinate_position(&v) != CoordPos::Inside {
                return false;
            }
            for cand in htree.locate_in_envelope_intersecting(at(v)) {
                let other = &holes[cand.data];
                if cand.data != i
                    && (!charge(other.exterior().0.len())
                        || other.coordinate_position(&v) == CoordPos::Inside)
                {
                    return false;
                }
            }
        }
    }
    if polys.len() > 1 {
        let ptree: BoxTree = RTree::bulk_load(
            polys
                .iter()
                .enumerate()
                .filter_map(|(i, p)| p.bounding_rect().map(|b| GeomWithData::new(rect(b), i)))
                .collect(),
        );
        for (i, p) in polys.iter().enumerate() {
            let v = p.exterior().0[0];
            for cand in ptree.locate_in_envelope_intersecting(at(v)) {
                let q = &polys[cand.data];
                let size =
                    q.exterior().0.len() + q.interiors().iter().map(|h| h.0.len()).sum::<usize>();
                if cand.data != i
                    && (!charge(size) || q.coordinate_position(&v) == CoordPos::Inside)
                {
                    return false;
                }
            }
        }
    }
    true
}

type RingKey = Vec<(u64, u64)>;

fn polygons_key(polys: &[Polygon]) -> Vec<(RingKey, Vec<RingKey>)> {
    let mut keys: Vec<_> = polys
        .iter()
        .map(|p| {
            let mut holes: Vec<RingKey> = p.interiors().iter().map(ring_key).collect();
            holes.sort();
            (ring_key(p.exterior()), holes)
        })
        .collect();
    keys.sort();
    keys
}

/// Canonical vertex cycle of a closed ring: rotated to start at its smallest
/// vertex, in whichever direction compares smaller.
fn ring_key(ring: &LineString) -> RingKey {
    let mut c: Vec<(u64, u64)> = ring.0.iter().map(|c| (c.x.to_bits(), c.y.to_bits())).collect();
    if c.len() > 1 && c.first() == c.last() {
        c.pop();
    }
    let Some(start) = (0..c.len()).min_by_key(|&i| c[i]) else {
        return c;
    };
    c.rotate_left(start);
    let mut rev = c.clone();
    rev[1..].reverse();
    c.min(rev)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct StMakeValid;

#[typetag::serde]
impl ScalarUDF for StMakeValid {
    fn name(&self) -> &'static str {
        "st_makevalid"
    }

    fn call(
        &self,
        inputs: FunctionArgs<Series>,
        _ctx: &daft_dsl::functions::scalar::EvalContext,
    ) -> DaftResult<Series> {
        unary_geom_to_geom(inputs.required(0)?, self.name(), apply_makevalid)
    }

    fn get_return_field(
        &self,
        inputs: FunctionArgs<ExprRef>,
        schema: &Schema,
    ) -> DaftResult<Field> {
        validate_geometry_field(&inputs, schema, 0, "geom", self.name())?;
        Ok(Field::new(self.name(), DataType::Geometry))
    }

    fn docstring(&self) -> &'static str {
        "Repairs invalid polygonal geometries (self-intersections, bowties, etc.), \
         returning a POLYGON when the repair has one part and a MULTIPOLYGON otherwise; valid \
         polygonal input is returned unchanged. Non-polygonal geometries (Point, LineString, ...) \
         are returned unchanged, since the pure-Rust engine only repairs areal geometries. \
         Returns null when the geometry cannot be repaired."
    }
}

#[must_use]
pub fn st_makevalid(geom: ExprRef) -> ExprRef {
    ScalarFn::builtin(StMakeValid, vec![geom]).into()
}

#[cfg(test)]
mod tests {
    use geo::{CoordsIter, Geometry};
    use wkt::TryFromWkt;

    use super::apply_makevalid;

    fn vertex_bits(g: &Geometry) -> Vec<(u64, u64)> {
        let mut v: Vec<(u64, u64)> = g
            .coords_iter()
            .map(|c| (c.x.to_bits(), c.y.to_bits()))
            .collect();
        v.sort_unstable();
        v.dedup();
        v
    }

    /// The crossing of a bowtie is GEOS's (PostGIS 3.5.4 / GEOS 3.14.1
    /// `ST_MakeValid`), not plain f64's `38.90095`.
    #[test]
    fn bowtie_crossing_matches_geos() {
        let bowtie = Geometry::try_from_wkt_str(
            "POLYGON((-77.007 38.9006,-77.0061 38.9013,-77.0061 38.9006,-77.007 38.9013,-77.007 38.9006))",
        )
        .unwrap();
        let geos = Geometry::try_from_wkt_str(
            "MULTIPOLYGON(((-77.00655 38.900949999999995,-77.0061 38.9013,-77.0061 38.9006,-77.00655 38.900949999999995)),\
             ((-77.007 38.9006,-77.007 38.9013,-77.00655 38.900949999999995,-77.007 38.9006)))",
        )
        .unwrap();
        let out = apply_makevalid(&bowtie).unwrap();
        assert_eq!(vertex_bits(&out), vertex_bits(&geos), "{out:?}");
    }

    fn polys(wkt: &str) -> Vec<geo::Polygon> {
        match Geometry::try_from_wkt_str(wkt).unwrap() {
            Geometry::Polygon(p) => vec![p],
            Geometry::MultiPolygon(mp) => mp.0,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn screen_proves_valid_polygons() {
        for wkt in [
            "POLYGON((0 0,4 0,4 4,0 4,0 0))",
            "POLYGON((0 0,0 4,4 4,4 0,0 0))",
            "POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,2 1,2 2,1 1),(5 5,6 5,6 6,5 6,5 5))",
            "MULTIPOLYGON(((0 0,1 0,1 1,0 0)),((5 5,6 5,6 6,5 5)))",
            // An island in a lake is valid.
            "MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2)),((4 4,6 4,6 6,4 6,4 4)))",
            "POLYGON((0 0,1 0,1 1,2 1,2 2,3 2,3 3,0 3,0 0))",
            // Repeated points are valid (OGC, GEOS).
            "POLYGON((0 0,4 0,4 0,4 4,0 4,0 0,0 0))",
        ] {
            assert!(super::proven_valid(&polys(wkt)), "{wkt}");
        }
    }

    #[test]
    fn screen_does_not_prove_invalid_or_touching_polygons() {
        for wkt in [
            "POLYGON((0 0,2 2,2 0,0 2,0 0))",                   // bowtie
            "POLYGON((0 0,4 0,4 4,0 4,0 0),(5 5,6 5,6 6,5 5))", // hole outside shell
            "POLYGON((0 0,9 0,9 9,0 9,0 0),(1 1,8 1,8 8,1 8,1 1),(3 3,4 3,4 4,3 3))", // nested holes
            "POLYGON((0 0,4 0,4 4,0 4,0 0),(0 0,1 1,2 1,0 0))", // hole touches shell (OGC-valid, not proven)
            "POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,3 1,3 3,1 3,1 1),(1 1,2 2,1 2,1 1))", // holes touch
            "MULTIPOLYGON(((0 0,2 0,2 2,0 2,0 0)),((1 1,3 1,3 3,1 3,1 1)))", // parts overlap
            "MULTIPOLYGON(((0 0,9 0,9 9,0 9,0 0)),((1 1,2 1,2 2,1 1)))", // part inside part
            "POLYGON((0 0,4 0,4 4,0 4,0 0,2 -1,0 0))",          // spike back to a vertex
            "POLYGON((0 0,2 0,4 0,4 4,0 4,0 0,1 0,0 0))",       // collinear overlap
            "POLYGON((0 0,1 0,2 0,0 0))",                       // zero area
            "POLYGON((0 0,1 0,1 0,0 0))",                       // < 3 distinct vertices
        ] {
            assert!(!super::proven_valid(&polys(wkt)), "{wkt}");
        }
    }

    /// Soundness: whatever the screen proves valid, geo's full check agrees.
    #[test]
    fn screen_never_proves_an_invalid_polygon() {
        use geo::{LineString, MultiPolygon, Polygon, Validation};
        let mut seed = 0x9E37_79B9_7F4A_7C15u64;
        let mut rnd = |lo: f64, hi: f64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            lo + (hi - lo) * ((seed >> 11) as f64 / (1u64 << 53) as f64)
        };
        let ring = |n: usize,
                    cx: f64,
                    cy: f64,
                    r: f64,
                    jitter: f64,
                    rnd: &mut dyn FnMut(f64, f64) -> f64| {
            let mut c: Vec<(f64, f64)> = (0..n)
                .map(|i| {
                    let a = 2.0 * std::f64::consts::PI * i as f64 / n as f64 + rnd(-jitter, jitter);
                    let rr = r * rnd(0.3, 1.0);
                    (cx + rr * a.cos(), cy + rr * a.sin())
                })
                .collect();
            if rnd(0.0, 1.0) < 0.3 {
                let i = (rnd(0.0, c.len() as f64) as usize).min(c.len() - 1);
                c.insert(i, c[i]);
            }
            c.push(c[0]);
            LineString::from(c)
        };
        let (mut proven, mut total) = (0, 0);
        for _ in 0..4000 {
            let n = 3 + (rnd(0.0, 12.0) as usize);
            let jitter = rnd(0.0, 3.0);
            let shell = ring(n, 0.0, 0.0, 10.0, jitter, &mut rnd);
            let holes = (0..(rnd(0.0, 3.0) as usize))
                .map(|_| {
                    let (x, y) = (rnd(-8.0, 8.0), rnd(-8.0, 8.0));
                    ring(
                        3 + (rnd(0.0, 5.0) as usize),
                        x,
                        y,
                        rnd(0.5, 4.0),
                        jitter,
                        &mut rnd,
                    )
                })
                .collect();
            let mut parts = vec![Polygon::new(shell, holes)];
            if rnd(0.0, 1.0) < 0.3 {
                let (x, y) = (rnd(-25.0, 25.0), rnd(-25.0, 25.0));
                parts.push(Polygon::new(
                    ring(
                        3 + (rnd(0.0, 6.0) as usize),
                        x,
                        y,
                        rnd(1.0, 8.0),
                        jitter,
                        &mut rnd,
                    ),
                    vec![],
                ));
            }
            total += 1;
            if super::proven_valid(&parts) {
                proven += 1;
                assert!(MultiPolygon::new(parts.clone()).is_valid(), "{parts:?}");
            }
        }
        // The generator must exercise both outcomes for the test to mean anything.
        assert!(
            proven > total / 20 && proven < total * 19 / 20,
            "{proven} of {total}"
        );
    }

    #[test]
    fn valid_polygon_is_returned_unchanged() {
        for wkt in [
            "POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,2 1,2 2,1 1))",
            // Repeated points included: PostGIS returns valid input unaltered.
            "POLYGON((0 0,10 0,10 0,10 10,0 10,0 10,0 0))",
        ] {
            let g = Geometry::try_from_wkt_str(wkt).unwrap();
            assert_eq!(apply_makevalid(&g), Some(g), "{wkt}");
        }
    }
}

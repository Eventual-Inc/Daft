//! Shared overlay engine for `st_union`, `st_intersection`, `st_difference`
//! and `st_symdifference`.
//!
//! - **Areal × areal** goes through `geo::BooleanOps` (i_overlay), followed by
//!   snapping (i_overlay rounds everything to an integer grid sized and
//!   centred by the inputs' extent): output vertices which came from an input
//!   are made bit-identical to it, and new vertices where an edge of one input
//!   crosses an edge of the other are recomputed from those two segments
//!   exactly as GEOS computes them ([`crate::crossing`]). Results therefore do
//!   not depend on the grid, and match GEOS.
//! - **Lines** are noded against the other input's lines (split at crossings
//!   and at the ends of shared segments), so line × line results follow GEOS:
//!   shared parts are found exactly, and results are split at the nodes.
//! - **Mixed dimensions** are combined PostGIS-style: lines are clipped by
//!   polygons, points are kept or dropped by an intersects test, and
//!   lower-dimensional parts covered by a higher-dimensional part of the result
//!   are absorbed into it.
//! - **Output type**: a single polygon is a `POLYGON`, several a `MULTIPOLYGON`
//!   (an empty result of two areal inputs is `MULTIPOLYGON EMPTY`); likewise
//!   `LINESTRING` / `MULTILINESTRING` and `POINT` / `MULTIPOINT`; mixed results
//!   are a `GEOMETRYCOLLECTION` (`GEOMETRYCOLLECTION EMPTY` when empty).
//!
//! Inputs are wrapped in [`Prepared`], so a broadcast literal (e.g. clipping
//! every row by one region) is decomposed and indexed once, not per row.
//!
//! Polygons that touch intersect in their shared boundary edges and touch
//! points (alongside any areal part), as in GEOS.

use geo::{
    BooleanOps, BoundingRect, Coord, CoordsIter, Geometry, GeometryCollection, Intersects, Line,
    LineString, MapCoords, MultiLineString, MultiPoint, MultiPolygon, Point, Rect,
    line_intersection::{LineIntersection, line_intersection},
    unary_union,
};

use crate::crossing::proper_crossing;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OverlayOp {
    Union,
    Intersection,
    Difference,
    SymDifference,
}

/// Areal results: one part → `Polygon`, otherwise `MultiPolygon` (incl. empty).
pub(crate) fn areal_geometry(mp: MultiPolygon) -> Geometry {
    if mp.0.len() == 1 {
        Geometry::Polygon(mp.0.into_iter().next().expect("len checked"))
    } else {
        Geometry::MultiPolygon(mp)
    }
}

/// An overlay operand, decomposed and indexed once.
pub(crate) struct Prepared {
    geom: Geometry,
    parts: Parts,
    rect: Option<Rect>,
    /// The input's vertices sorted by x, for snapping output vertices back.
    coords: Vec<Coord>,
    areal: bool,
    /// R-tree of the polygon rings, for large polygonal operands only (built
    /// once per broadcast literal); enables the disjoint/contained fast path.
    rings: Option<Segs>,
    /// R-tree of all ring and line segments, built on first use by the
    /// snapper (once per broadcast literal) when a result has a crossing vertex.
    segs: std::sync::OnceLock<Segs>,
}

/// Polygonal operands with more ring segments than this get a ring index.
const RING_INDEX_MIN_SEGMENTS: usize = 64;

impl Prepared {
    pub(crate) fn new(geom: Geometry) -> Self {
        let mut parts = Parts::of(&geom);
        let rect = geom.bounding_rect();
        let mut coords: Vec<Coord> = geom.coords_iter().collect();
        coords.sort_by(|a, b| a.x.total_cmp(&b.x));
        // Polygons gathered from separate GeometryCollection members may
        // overlap; the even-odd boolean ops would treat their overlap as
        // outside. Dissolve them first (unary_union uses the non-zero rule). A
        // MultiPolygon is kept as-is: an overlapping one is invalid input.
        if matches!(geom, Geometry::GeometryCollection(_)) && parts.areas.0.len() > 1 {
            let rings = segments(&boundary_lines(&parts.areas));
            let snap = Snapper::new(
                rect,
                None,
                [&coords, &[]],
                [Some(SegSource::Ready(&rings)), None],
            );
            parts.areas = snap.snap(unary_union(parts.areas.0.iter()));
        }
        let areal = is_areal_type(&geom);
        let only_areas = parts.points.is_empty() && parts.lines.is_empty();
        let rings = (only_areas && coords.len() > RING_INDEX_MIN_SEGMENTS)
            .then(|| segments(&boundary_lines(&parts.areas)));
        Self {
            geom,
            parts,
            rect,
            coords,
            areal,
            rings,
            segs: std::sync::OnceLock::new(),
        }
    }

    /// Every ring and line segment of this operand, R-tree indexed.
    fn segs(&self) -> &Segs {
        // `rings` exists only for polygon-only operands, where it is all the linework.
        if let Some(rings) = &self.rings {
            return rings;
        }
        self.segs.get_or_init(|| {
            let mut lines = boundary_lines(&self.parts.areas);
            lines.extend(self.parts.lines.iter().cloned());
            segments(&lines)
        })
    }
}

/// Run `op` on two prepared geometries. Returns `None` if the engine panics.
pub(crate) fn overlay(a: &Prepared, b: &Prepared, op: OverlayOp) -> Option<Geometry> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| overlay_inner(a, b, op))).ok()
}

/// The union of `g`'s polygons (overlaps and shared edges dissolved) with every
/// input vertex kept exact, as GEOS returns `buffer(g, 0)`. Returns `None` if
/// the engine panics.
pub(crate) fn dissolve_areas(g: Geometry) -> Option<MultiPolygon> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let p = Prepared::new(g);
        let snap = Snapper::new(
            p.rect,
            None,
            [&p.coords, &[]],
            [Some(SegSource::Lazy(&p)), None],
        );
        snap.snap_areal(boolean_op(
            &p.parts.areas,
            &MultiPolygon::empty(),
            OverlayOp::Union,
        ))
    }))
    .ok()
}

/// Make `out`, an areal result computed from `input` by some other engine, use
/// exact coordinates: a vertex within rounding distance of an input vertex
/// becomes that vertex, and one at a crossing of two input segments becomes
/// the crossing as GEOS computes it (see [`Snapper`]).
pub(crate) fn snap_to_input(input: &Geometry, out: MultiPolygon) -> MultiPolygon {
    let p = Prepared::new(input.clone());
    let snap = Snapper::new(
        p.rect,
        None,
        [&p.coords, &[]],
        [Some(SegSource::Lazy(&p)), None],
    );
    snap.snap_areal(out)
}

/// True for polygonal geometry types (and collections made only of them).
fn is_areal_type(g: &Geometry) -> bool {
    match g {
        Geometry::Polygon(_)
        | Geometry::MultiPolygon(_)
        | Geometry::Rect(_)
        | Geometry::Triangle(_) => true,
        Geometry::GeometryCollection(gc) => !gc.0.is_empty() && gc.iter().all(is_areal_type),
        _ => false,
    }
}

struct Parts {
    points: Vec<Point>,
    lines: Vec<LineString>,
    areas: MultiPolygon,
}

impl Parts {
    fn empty() -> Self {
        Self {
            points: vec![],
            lines: vec![],
            areas: MultiPolygon::empty(),
        }
    }

    fn of(g: &Geometry) -> Self {
        let mut parts = Self::empty();
        parts.add(g);
        parts
    }

    fn add(&mut self, g: &Geometry) {
        match g {
            Geometry::Point(p) => {
                if !p.x().is_nan() && !p.y().is_nan() {
                    self.points.push(*p);
                }
            }
            Geometry::MultiPoint(mp) => self.points.extend(mp.iter().copied()),
            Geometry::Line(l) => self.lines.push(LineString::new(vec![l.start, l.end])),
            Geometry::LineString(ls) => {
                if ls.0.len() >= 2 {
                    self.lines.push(ls.clone());
                }
            }
            Geometry::MultiLineString(m) => {
                self.lines
                    .extend(m.iter().filter(|ls| ls.0.len() >= 2).cloned());
            }
            Geometry::Polygon(p) => {
                if !p.exterior().0.is_empty() {
                    self.areas.0.push(p.clone());
                }
            }
            Geometry::MultiPolygon(mp) => {
                self.areas
                    .0
                    .extend(mp.iter().filter(|p| !p.exterior().0.is_empty()).cloned());
            }
            Geometry::Rect(r) => self.areas.0.push(r.to_polygon()),
            Geometry::Triangle(t) => self.areas.0.push(t.to_polygon()),
            Geometry::GeometryCollection(gc) => gc.iter().for_each(|m| self.add(m)),
        }
    }

    fn into_geometry(mut self, areal_inputs: bool) -> Geometry {
        dedupe_points(&mut self.points);
        dedupe_lines(&mut self.lines);
        let mut members: Vec<Geometry> = Vec::new();
        if !self.areas.0.is_empty() {
            members.push(areal_geometry(self.areas));
        }
        match self.lines.len() {
            0 => {}
            1 => members.push(Geometry::LineString(self.lines.pop().expect("len checked"))),
            _ => members.push(Geometry::MultiLineString(MultiLineString::new(self.lines))),
        }
        match self.points.len() {
            0 => {}
            1 => members.push(Geometry::Point(self.points[0])),
            _ => members.push(Geometry::MultiPoint(MultiPoint::new(self.points))),
        }
        match members.len() {
            0 if areal_inputs => Geometry::MultiPolygon(MultiPolygon::empty()),
            1 => members.pop().expect("len checked"),
            _ => Geometry::GeometryCollection(GeometryCollection::new_from(members)),
        }
    }
}

/// Where an operand lies relative to a large polygonal one whose rings do not
/// come near it: entirely inside, or entirely outside.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Placement {
    Inside,
    Outside,
}

/// If `big`'s rings do not meet `small`'s bbox, `small` (polygons only) lies in
/// one face of `big`; one point-in-polygon test says which.
fn placement(big: &Prepared, small: &Prepared) -> Option<Placement> {
    use geo::coordinate_position::{CoordPos, CoordinatePosition};
    let rings = big.rings.as_ref()?;
    let rect = small.rect?;
    if !small.parts.points.is_empty()
        || !small.parts.lines.is_empty()
        || small.parts.areas.0.is_empty()
    {
        return None;
    }
    if rings.near(rect).next().is_some() {
        return None;
    }
    let probe = *small.parts.areas.0[0].exterior().0.first()?;
    match big.parts.areas.coordinate_position(&probe) {
        CoordPos::Inside => Some(Placement::Inside),
        CoordPos::Outside => Some(Placement::Outside),
        CoordPos::OnBoundary => None,
    }
}

/// Overlay of two polygon sets when one lies wholly inside or outside the
/// other: no boolean op is needed, and every vertex stays exact. Returns `None`
/// when the case needs a real overlay (e.g. cutting a hole).
fn overlay_fast_path(a: &Prepared, b: &Prepared, op: OverlayOp) -> Option<Geometry> {
    if !(a.areal && b.areal) {
        return None;
    }
    let both = |x: &MultiPolygon, y: &MultiPolygon| {
        MultiPolygon::new(x.0.iter().chain(&y.0).cloned().collect())
    };
    let (ma, mb) = (&a.parts.areas, &b.parts.areas);
    let empty = MultiPolygon::empty;
    let out = if let Some(place) = placement(a, b) {
        // b is inside or outside a.
        match (op, place) {
            (OverlayOp::Intersection, Placement::Inside) => mb.clone(),
            (OverlayOp::Intersection, Placement::Outside) => empty(),
            (OverlayOp::Union, Placement::Inside) => ma.clone(),
            (OverlayOp::Union | OverlayOp::SymDifference, Placement::Outside) => both(ma, mb),
            (OverlayOp::Difference, Placement::Outside) => ma.clone(),
            _ => return None,
        }
    } else {
        // a is inside or outside b.
        let place = placement(b, a)?;
        match (op, place) {
            (OverlayOp::Intersection, Placement::Inside) => ma.clone(),
            (OverlayOp::Intersection, Placement::Outside) => empty(),
            (OverlayOp::Difference, Placement::Inside) => empty(),
            (OverlayOp::Difference, Placement::Outside) => ma.clone(),
            (OverlayOp::Union, Placement::Inside) => mb.clone(),
            (OverlayOp::Union | OverlayOp::SymDifference, Placement::Outside) => both(ma, mb),
            _ => return None,
        }
    };
    Some(areal_geometry(out))
}

fn overlay_inner(a: &Prepared, b: &Prepared, op: OverlayOp) -> Geometry {
    if let Some(fast) = overlay_fast_path(a, b, op) {
        return fast;
    }
    let (pa, pb) = (&a.parts, &b.parts);
    let snap = Snapper::new(
        a.rect,
        b.rect,
        [&a.coords, &b.coords],
        [Some(SegSource::Lazy(a)), Some(SegSource::Lazy(b))],
    );
    let areal_inputs = a.areal && b.areal;

    let bool_op = |x: &MultiPolygon, y: &MultiPolygon| -> MultiPolygon {
        snap.snap_areal(boolean_op(x, y, op))
    };
    // Parts of `lines` outside (`invert`) or inside `areas`.
    let clip = |lines: Vec<LineString>, areas: &MultiPolygon, invert: bool| -> Vec<LineString> {
        if lines.is_empty() || areas.0.is_empty() {
            return if invert { lines } else { vec![] };
        }
        let clipped = areas.clip(&MultiLineString::new(lines), invert);
        let clipped: Vec<LineString> = snap
            .snap(clipped)
            .0
            .into_iter()
            .filter(|ls| ls.0.len() >= 2)
            .collect();
        // Split where the lines touch the polygon boundary, as GEOS does.
        chain(&node(&clipped, &segments(&boundary_lines(areas))), |_| true)
    };
    let (sa, sb) = (segments(&pa.lines), segments(&pb.lines));
    let (noded_a, noded_b) = (node(&pa.lines, &sb), node(&pb.lines, &sa));

    let out = match op {
        OverlayOp::Intersection => {
            let areas = if pa.areas.0.is_empty() || pb.areas.0.is_empty() {
                MultiPolygon::empty()
            } else {
                bool_op(&pa.areas, &pb.areas)
            };
            // Shared parts of the two line sets, then their isolated crossings.
            let mut lines = chain(&noded_a, |piece| piece.shared);
            let mut points = crossing_points(&sa.lines, &sb);
            for (l, other) in [(&pa.lines, &pb.areas), (&pb.lines, &pa.areas)] {
                lines.extend(clip(l.clone(), other, false));
                // A line touching a polygon only at isolated points: those points.
                points.extend(crossing_points(
                    &segment_list(l),
                    &segments(&boundary_lines(other)),
                ));
            }
            points.extend(pa.points.iter().filter(|p| b.geom.intersects(*p)).copied());
            points.extend(pb.points.iter().filter(|p| a.geom.intersects(*p)).copied());
            // Polygons that touch: their shared boundary edges and touch points, as
            // GEOS returns them. Parts on the areal result's boundary are absorbed below.
            if !pa.areas.0.is_empty() && !pb.areas.0.is_empty() {
                let (touch_lines, touch_points) = boundary_touches(&pa.areas, &pb.areas);
                lines.extend(touch_lines);
                points.extend(touch_points);
            }
            // Lower-dimensional parts covered by a higher-dimensional part are absorbed.
            absorb(points, lines, areas, &clip, snap.tolerance)
        }
        OverlayOp::Difference => {
            let areas = if pb.areas.0.is_empty() || pa.areas.0.is_empty() {
                pa.areas.clone()
            } else {
                bool_op(&pa.areas, &pb.areas)
            };
            let lines = chain(&noded_a, |piece| !piece.shared);
            let lines = clip(lines, &pb.areas, true);
            let points = pa
                .points
                .iter()
                .filter(|p| !b.geom.intersects(*p))
                .copied()
                .collect();
            Parts {
                points,
                lines,
                areas,
            }
        }
        OverlayOp::Union => {
            let areas = match (pa.areas.0.is_empty(), pb.areas.0.is_empty()) {
                (true, _) => pb.areas.clone(),
                (_, true) => pa.areas.clone(),
                _ => bool_op(&pa.areas, &pb.areas),
            };
            let mut lines = chain(&noded_a, |_| true);
            lines.extend(chain(&noded_b, |piece| !piece.shared));
            let points = pa.points.iter().chain(&pb.points).copied().collect();
            absorb(points, lines, areas, &clip, snap.tolerance)
        }
        OverlayOp::SymDifference => {
            let areas = match (pa.areas.0.is_empty(), pb.areas.0.is_empty()) {
                (true, _) => pb.areas.clone(),
                (_, true) => pa.areas.clone(),
                _ => bool_op(&pa.areas, &pb.areas),
            };
            let mut lines = clip(chain(&noded_a, |piece| !piece.shared), &pb.areas, true);
            lines.extend(clip(
                chain(&noded_b, |piece| !piece.shared),
                &pa.areas,
                true,
            ));
            let mut points: Vec<Point> = pa
                .points
                .iter()
                .filter(|p| !b.geom.intersects(*p))
                .copied()
                .collect();
            points.extend(pb.points.iter().filter(|p| !a.geom.intersects(*p)));
            absorb(points, lines, areas, &clip, snap.tolerance)
        }
    };
    out.into_geometry(areal_inputs)
}

/// A coordinate i_overlay can read (orphan-rule newtype).
#[derive(Clone, Copy)]
struct OverlayPt(Coord);

impl i_overlay::i_float::float::compatible::FloatPointCompatible for OverlayPt {
    type Scalar = f64;

    fn from_xy(x: f64, y: f64) -> Self {
        Self(Coord { x, y })
    }

    fn x(&self) -> f64 {
        self.0.x
    }

    fn y(&self) -> f64 {
        self.0.y
    }
}

/// `geo::BooleanOps::boolean_op` (even-odd fill, OGC output), except that
/// collinear vertices are kept, as GEOS keeps them: every input vertex on the
/// result's boundary, and every node where the other input touches or crosses
/// an edge. geo's options drop both, which changes the result's bytes.
fn boolean_op(x: &MultiPolygon, y: &MultiPolygon, op: OverlayOp) -> MultiPolygon {
    use i_overlay::{
        core::{fill_rule::FillRule, overlay_rule::OverlayRule},
        float::overlay::{FloatOverlay, OverlayOptions},
    };
    // i_overlay paths are implicitly closed: drop each ring's closing vertex.
    let paths = |mp: &MultiPolygon| -> Vec<Vec<OverlayPt>> {
        mp.iter()
            .flat_map(|p| std::iter::once(p.exterior()).chain(p.interiors()))
            .map(|r| match r.0.split_last() {
                Some((_, open)) => open.iter().copied().map(OverlayPt).collect(),
                None => vec![],
            })
            .collect()
    };
    let rule = match op {
        OverlayOp::Union => OverlayRule::Union,
        OverlayOp::Intersection => OverlayRule::Intersect,
        OverlayOp::Difference => OverlayRule::Difference,
        OverlayOp::SymDifference => OverlayRule::Xor,
    };
    // i_overlay 4.5.2 looped forever in its OGC shape extraction with
    // `preserve_input_collinear` on some valid inputs (on pbldg, a 7-vertex
    // building against a 23,881-vertex raster-traced parcel ran for hours);
    // 9.2.1 returns in milliseconds.
    let mut options = OverlayOptions::ogc();
    options.preserve_input_collinear = true;
    options.preserve_output_collinear = true;
    let shapes =
        FloatOverlay::with_subj_and_clip_custom(&paths(x), &paths(y), options, Default::default())
            .overlay(rule, FillRule::EvenOdd);
    MultiPolygon::new(
        shapes
            .into_iter()
            .map(|shape| {
                let mut rings = shape.into_iter().map(|path| {
                    let mut ring = LineString::new(path.into_iter().map(|p| p.0).collect());
                    ring.close();
                    ring
                });
                let exterior = rings.next().unwrap_or_else(LineString::empty);
                geo::Polygon::new(exterior, rings.collect())
            })
            .collect(),
    )
}

/// Clips lines by polygons: `(lines, areas, invert)` → the parts outside
/// (`invert`) or inside `areas`.
type ClipFn<'a> = dyn Fn(Vec<LineString>, &MultiPolygon, bool) -> Vec<LineString> + 'a;

/// Absorption: drop line parts inside or on `areas`, and points covered by
/// `areas` or by the remaining lines.
///
/// `areas`' vertices sit on i_overlay's grid (only input vertices are snapped
/// back exactly), so a part lying on its boundary — e.g. a crossing point of the
/// two inputs' boundaries — may miss it by up to `tol`; "on the boundary" is
/// therefore tested within `tol`, against an R-tree of the boundary segments.
fn absorb(
    points: Vec<Point>,
    lines: Vec<LineString>,
    areas: MultiPolygon,
    clip: &ClipFn<'_>,
    tol: f64,
) -> Parts {
    use geo::{Distance, Euclidean};
    let lines = clip(lines, &areas, true);
    if lines.is_empty() && points.is_empty() {
        return Parts {
            points,
            lines,
            areas,
        };
    }
    // Few candidates (the usual case: a couple of boundary crossings) are tested
    // by a linear scan; many (e.g. a long shared edge) through an R-tree.
    let ring_segs = segment_list(&boundary_lines(&areas));
    let candidates = points.len() + lines.iter().map(|l| l.0.len()).sum::<usize>();
    let boundary = (candidates.saturating_mul(ring_segs.len()) > 200_000)
        .then(|| Segs::new(ring_segs.clone()));
    let on_boundary = |c: Coord| {
        let Some(boundary) = &boundary else {
            return ring_segs
                .iter()
                .any(|l| Euclidean.distance(&Point::from(c), l) <= tol);
        };
        let probe = Rect::new(
            Coord {
                x: c.x - tol,
                y: c.y - tol,
            },
            Coord {
                x: c.x + tol,
                y: c.y + tol,
            },
        );
        boundary
            .near(probe)
            .any(|l| Euclidean.distance(&Point::from(c), l) <= tol)
    };
    let midpoint = |l: Line| Coord {
        x: f64::midpoint(l.start.x, l.end.x),
        y: f64::midpoint(l.start.y, l.end.y),
    };
    let lines: Vec<LineString> = lines
        .into_iter()
        .filter(|ls| !ls.lines().all(|l| on_boundary(midpoint(l))))
        .collect();
    let line_segs = segments(&lines);
    // `areas.intersects` is a linear scan per point; with many points (two
    // dense boundaries crossing ~1e5 times) it dominated, so they use an index.
    let interior = (points.len().saturating_mul(ring_segs.len()) > 200_000)
        .then(|| InteriorIndex::new(&areas));
    let points = points
        .into_iter()
        .filter(|p| {
            !on_boundary(p.0)
                && !is_on(p.0, &line_segs)
                && !match &interior {
                    // Off the boundary here, so "intersects" means "inside".
                    Some(index) => index.contains_interior(p.0),
                    None => areas.intersects(p),
                }
        })
        .collect();
    Parts {
        points,
        lines,
        areas,
    }
}

/// Point-in-MultiPolygon for many query points not on the boundary: the parity
/// of a ray to +x crossing each ring, over an R-tree of the ring segments. As
/// `Intersects` for such points, a point is inside when it is inside some
/// polygon's exterior ring and none of that polygon's holes.
struct InteriorIndex {
    /// Each segment with its polygon and ring (0 = exterior).
    segs: Vec<(Line, usize, usize)>,
    tree: SegTree,
    max_x: f64,
}

impl InteriorIndex {
    fn new(areas: &MultiPolygon) -> Self {
        let segs: Vec<(Line, usize, usize)> = areas
            .iter()
            .enumerate()
            .flat_map(|(pi, p)| {
                std::iter::once(p.exterior())
                    .chain(p.interiors())
                    .enumerate()
                    .flat_map(move |(ri, r)| r.lines().map(move |l| (l, pi, ri)))
            })
            .collect();
        let max_x = segs
            .iter()
            .map(|(l, _, _)| l.start.x.max(l.end.x))
            .fold(f64::NEG_INFINITY, f64::max);
        let items = segs
            .iter()
            .enumerate()
            .map(|(i, (l, _, _))| {
                let r = l.bounding_rect();
                rstar::primitives::GeomWithData::new(
                    rstar::primitives::Rectangle::from_corners(
                        [r.min().x, r.min().y],
                        [r.max().x, r.max().y],
                    ),
                    i,
                )
            })
            .collect();
        Self {
            segs,
            tree: rstar::RTree::bulk_load(items),
            max_x,
        }
    }

    /// `p` must not lie on any ring.
    fn contains_interior(&self, p: Coord) -> bool {
        use geo::kernels::{Kernel, Orientation, RobustKernel};
        if !(p.x <= self.max_x) {
            return false;
        }
        let ray = rstar::AABB::from_corners([p.x, p.y], [self.max_x, p.y]);
        let mut crossed: Vec<(usize, usize)> = self
            .tree
            .locate_in_envelope_intersecting(ray)
            .filter_map(|item| {
                let (l, pi, ri) = self.segs[item.data];
                // Half-open in y, so a vertex on the ray is counted once.
                if (l.start.y > p.y) == (l.end.y > p.y) {
                    return None;
                }
                let side = RobustKernel::orient2d(l.start, l.end, p);
                let right_of_p = if l.end.y > l.start.y {
                    side == Orientation::CounterClockwise
                } else {
                    side == Orientation::Clockwise
                };
                right_of_p.then_some((pi, ri))
            })
            .collect();
        crossed.sort_unstable();
        // Rings crossed an odd number of times contain `p`.
        let mut odd: Vec<(usize, usize)> = vec![];
        for run in crossed.chunk_by(|x, y| x == y) {
            if run.len() % 2 == 1 {
                odd.push(run[0]);
            }
        }
        odd.iter()
            .any(|&(pi, ri)| ri == 0 && !odd.iter().any(|&(pj, rj)| pj == pi && rj != 0))
    }
}

/// Where two polygon sets' boundaries touch: their shared edges (split at
/// nodes, as GEOS does) and isolated touch/crossing points. One R-tree query
/// per boundary segment of `a`; pieces are only built near `b`'s boundary.
fn boundary_touches(a: &MultiPolygon, b: &MultiPolygon) -> (Vec<LineString>, Vec<Point>) {
    let (Some(ra), Some(rb)) = (a.bounding_rect(), b.bounding_rect()) else {
        return (vec![], vec![]);
    };
    // Only segments inside the other side's bbox can touch it. This keeps the
    // common "small feature vs. large region" case proportional to the feature.
    let rings = |m: &MultiPolygon| -> Vec<Line> {
        m.iter()
            .flat_map(|p| std::iter::once(p.exterior()).chain(p.interiors()))
            .flat_map(|r| r.lines())
            .filter(|l| l.start != l.end)
            .collect()
    };
    let sb = Segs::new(
        rings(b)
            .into_iter()
            .filter(|l| l.bounding_rect().intersects(&ra))
            .collect(),
    );
    if sb.lines.is_empty() {
        return (vec![], vec![]);
    }
    let (mut lines, mut points, mut shared_runs) = (vec![], vec![], vec![]);
    for seg in rings(a)
        .into_iter()
        .filter(|l| l.bounding_rect().intersects(&rb))
    {
        let near: Vec<&Line> = sb.near(seg.bounding_rect()).collect();
        if near.is_empty() {
            continue;
        }
        let mut cuts: Vec<(f64, Coord)> = vec![];
        let mut cands = PieceCandidates::default();
        for o in near {
            match line_intersection(seg, *o) {
                Some(LineIntersection::SinglePoint { intersection, .. }) => {
                    points.push(Point::from(intersection));
                    cuts.push((param(seg, intersection), intersection));
                    cands.crossing(intersection, *o);
                }
                Some(LineIntersection::Collinear { intersection }) => {
                    shared_runs.push(intersection);
                    cuts.push((param(seg, intersection.start), intersection.start));
                    cuts.push((param(seg, intersection.end), intersection.end));
                    cands.collinear.push(*o);
                }
                None => {}
            }
        }
        cands.finish();
        cuts.retain(|(t, c)| *t > 0.0 && *t < 1.0 && *c != seg.start && *c != seg.end);
        cuts.sort_by(|x, y| x.0.total_cmp(&y.0));
        cuts.dedup_by(|x, y| x.1 == y.1);
        let mut start = seg.start;
        for c in cuts
            .into_iter()
            .map(|(_, c)| c)
            .chain(std::iter::once(seg.end))
        {
            let piece = Line::new(start, c);
            // Every vertex of a shared run lies on `b`, so it is a node: each
            // shared piece is its own line (GEOS splits there too).
            if cands.contains_piece(piece) {
                lines.push(LineString::new(vec![piece.start, piece.end]));
            }
            start = c;
        }
    }
    // A touch point lying on a shared edge is part of that edge.
    if !shared_runs.is_empty() {
        let shared = Segs::new(shared_runs);
        points.retain(|p| !is_on(p.0, &shared));
    }
    (lines, points)
}

/// The rings of `areas` as lines.
fn boundary_lines(areas: &MultiPolygon) -> Vec<LineString> {
    areas
        .iter()
        .flat_map(|p| std::iter::once(p.exterior()).chain(p.interiors()))
        .cloned()
        .collect()
}

type SegTree =
    rstar::RTree<rstar::primitives::GeomWithData<rstar::primitives::Rectangle<[f64; 2]>, usize>>;

/// The non-degenerate segments of a set of lines, R-tree indexed so that
/// noding two polygon boundaries is ~O((n + m) log n), not O(n·m).
struct Segs {
    lines: Vec<Line>,
    tree: SegTree,
}

impl Segs {
    fn near(&self, r: Rect) -> impl Iterator<Item = &Line> + '_ {
        let env = rstar::AABB::from_corners([r.min().x, r.min().y], [r.max().x, r.max().y]);
        self.tree
            .locate_in_envelope_intersecting(env)
            .map(|item| &self.lines[item.data])
    }
}

/// Every non-degenerate segment of `lines`, unindexed.
fn segment_list(lines: &[LineString]) -> Vec<Line> {
    lines
        .iter()
        .flat_map(|ls| ls.lines())
        .filter(|l| l.start != l.end)
        .collect()
}

/// Every non-degenerate segment of `lines`.
fn segments(lines: &[LineString]) -> Segs {
    Segs::new(
        lines
            .iter()
            .flat_map(|ls| ls.lines())
            .filter(|l| l.start != l.end)
            .collect(),
    )
}

impl Segs {
    fn new(lines: Vec<Line>) -> Self {
        let items = lines
            .iter()
            .enumerate()
            .map(|(i, l)| {
                let r = l.bounding_rect();
                rstar::primitives::GeomWithData::new(
                    rstar::primitives::Rectangle::from_corners(
                        [r.min().x, r.min().y],
                        [r.max().x, r.max().y],
                    ),
                    i,
                )
            })
            .collect();
        Self {
            lines,
            tree: rstar::RTree::bulk_load(items),
        }
    }
}

/// Isolated crossing/touching points between two segment sets (not points
/// that lie on a shared segment).
fn crossing_points(a: &[Line], b: &Segs) -> Vec<Point> {
    let mut points = vec![];
    let mut shared = vec![];
    for la in a {
        for lb in b.near(la.bounding_rect()) {
            match line_intersection(*la, *lb) {
                Some(LineIntersection::SinglePoint { intersection, .. }) => {
                    points.push(Point::from(intersection));
                }
                Some(LineIntersection::Collinear { intersection }) => shared.push(intersection),
                None => {}
            }
        }
    }
    if !shared.is_empty() {
        let shared = Segs::new(shared);
        points.retain(|p| !is_on(p.0, &shared));
    }
    points
}

/// A piece of a noded input line, and whether it lies on the other input.
#[derive(Clone, Copy)]
struct Piece {
    line: Line,
    shared: bool,
}

/// Noded lines of one input against the other.
struct Noded {
    /// Per input line, its pieces in order.
    lines: Vec<Vec<Piece>>,
    /// Nodes: crossing/touching points with the other input, and input
    /// vertices that lie on it (as bit patterns). Results are split here.
    nodes: std::collections::HashSet<(u64, u64)>,
}

/// Split every segment of `lines` at the points where it meets `other`
/// (crossings, touches, and the ends of collinear overlaps), and mark each
/// piece as shared or not. After noding, a piece is either entirely on one of
/// `other`'s segments or shares at most points with it.
fn node(lines: &[LineString], other: &Segs) -> Noded {
    let mut nodes = std::collections::HashSet::new();
    let lines = lines
        .iter()
        .map(|ls| {
            let mut pieces = vec![];
            for seg in ls.lines().filter(|l| l.start != l.end) {
                let near: Vec<&Line> = other.near(seg.bounding_rect()).collect();
                if near.is_empty() {
                    // Nothing of `other` near this segment: one unshared piece, no node.
                    pieces.push(Piece {
                        line: seg,
                        shared: false,
                    });
                    continue;
                }
                let mut cuts: Vec<(f64, Coord)> = vec![];
                let mut cands = PieceCandidates::default();
                for o in near {
                    match line_intersection(seg, *o) {
                        Some(LineIntersection::SinglePoint { intersection, .. }) => {
                            cuts.push((param(seg, intersection), intersection));
                            nodes.insert(bits(intersection));
                            cands.crossing(intersection, *o);
                        }
                        Some(LineIntersection::Collinear { intersection }) => {
                            cuts.push((param(seg, intersection.start), intersection.start));
                            cuts.push((param(seg, intersection.end), intersection.end));
                            cands.collinear.push(*o);
                        }
                        None => {}
                    }
                }
                cands.finish();
                cuts.retain(|(t, c)| *t > 0.0 && *t < 1.0 && *c != seg.start && *c != seg.end);
                cuts.sort_by(|x, y| x.0.total_cmp(&y.0));
                cuts.dedup_by(|x, y| x.1 == y.1);
                if !pieces.is_empty() && is_on(seg.start, other) {
                    nodes.insert(bits(seg.start));
                }
                let mut start = seg.start;
                for c in cuts
                    .into_iter()
                    .map(|(_, c)| c)
                    .chain(std::iter::once(seg.end))
                {
                    let line = Line::new(start, c);
                    pieces.push(Piece {
                        line,
                        shared: cands.contains_piece(line),
                    });
                    start = c;
                }
            }
            pieces
        })
        .collect();
    Noded { lines, nodes }
}

/// True when `c` lies on one of `other`'s segments.
fn is_on(c: Coord, other: &Segs) -> bool {
    let p = Point::from(c);
    other.near(Rect::new(c, c)).any(|o| o.intersects(&p))
}

fn bits(c: Coord) -> (u64, u64) {
    (c.x.to_bits(), c.y.to_bits())
}

/// Position of `c` along `seg`, as a fraction of its length.
fn param(seg: Line, c: Coord) -> f64 {
    let d = seg.delta();
    if d.x.abs() >= d.y.abs() {
        (c.x - seg.start.x) / d.x
    } else {
        (c.y - seg.start.y) / d.y
    }
}

/// True when `line` lies on one of `cands`.
fn lies_on_any<'a>(line: Line, cands: impl IntoIterator<Item = &'a Line>) -> bool {
    cands.into_iter().any(|o| {
        matches!(
            line_intersection(line, *o),
            Some(LineIntersection::Collinear { intersection })
                if (intersection.start == line.start && intersection.end == line.end)
                    || (intersection.start == line.end && intersection.end == line.start)
        )
    })
}

/// The segments of the other input that a piece of one noded segment `seg`
/// can lie on, so each piece is tested against a few, not every segment near
/// it. Re-querying the R-tree per piece made noding O(k^2) per segment when
/// k segments cross it (two dense stars ran for minutes).
///
/// A segment containing a piece of `seg` either overlaps `seg` collinearly, or
/// (only through rounding, for a tiny piece between two nearly coincident
/// crossings, whose direction is noise) passes through both of the piece's
/// end points, which are cut points; so it was recorded at one of them.
#[derive(Default)]
struct PieceCandidates {
    collinear: Vec<Line>,
    /// Segments by the bits of the cut point they produced, sorted by key.
    at_cut: Vec<((u64, u64), Line)>,
}

impl PieceCandidates {
    fn crossing(&mut self, at: Coord, o: Line) {
        self.at_cut.push((bits(at), o));
    }

    fn finish(&mut self) {
        self.at_cut.sort_by_key(|(k, _)| *k);
    }

    fn at(&self, c: Coord) -> impl Iterator<Item = &Line> {
        let k = bits(c);
        let from = self.at_cut.partition_point(|(x, _)| *x < k);
        self.at_cut[from..]
            .iter()
            .take_while(move |(x, _)| *x == k)
            .map(|(_, l)| l)
    }

    fn contains_piece(&self, piece: Line) -> bool {
        lies_on_any(
            piece,
            self.collinear
                .iter()
                .chain(self.at(piece.start))
                .chain(self.at(piece.end)),
        )
    }
}

/// Join the kept pieces of each noded line into linestrings. Consecutive kept
/// pieces are joined unless the point between them is a node — where the
/// shared/unshared state changes, a crossing with the other input, or an input
/// vertex lying on it — so results are split at nodes as GEOS's are.
fn chain(noded: &Noded, keep: impl Fn(&Piece) -> bool) -> Vec<LineString> {
    let mut out = vec![];
    for pieces in &noded.lines {
        let mut current: Vec<Coord> = vec![];
        let mut prev: Option<&Piece> = None;
        for piece in pieces {
            if !keep(piece) {
                if current.len() >= 2 {
                    out.push(LineString::new(std::mem::take(&mut current)));
                }
                current.clear();
                prev = None;
                continue;
            }
            let joins = prev.is_some_and(|p| {
                p.line.end == piece.line.start
                    && p.shared == piece.shared
                    && !noded.nodes.contains(&bits(piece.line.start))
            });
            if !joins {
                if current.len() >= 2 {
                    out.push(LineString::new(std::mem::take(&mut current)));
                }
                current.clear();
                current.push(piece.line.start);
            }
            current.push(piece.line.end);
            prev = Some(piece);
        }
        if current.len() >= 2 {
            out.push(LineString::new(current));
        }
    }
    out
}

/// Drop lines identical to an earlier one (in either direction).
fn dedupe_lines(lines: &mut Vec<LineString>) {
    let mut seen: std::collections::HashSet<Vec<(u64, u64)>> = std::collections::HashSet::new();
    lines.retain(|ls| {
        let fwd: Vec<(u64, u64)> =
            ls.0.iter()
                .map(|c| (c.x.to_bits(), c.y.to_bits()))
                .collect();
        let mut rev = fwd.clone();
        rev.reverse();
        seen.insert(fwd.min(rev))
    });
}

fn dedupe_points(points: &mut Vec<Point>) {
    points.sort_by(|p, q| p.x().total_cmp(&q.x()).then(p.y().total_cmp(&q.y())));
    points.dedup();
}

/// Where the snapper finds an operand's segments.
enum SegSource<'a> {
    /// Built on first use and cached on the operand.
    Lazy(&'a Prepared),
    Ready(&'a Segs),
}

impl SegSource<'_> {
    fn get(&self) -> &Segs {
        match self {
            SegSource::Lazy(p) => p.segs(),
            SegSource::Ready(s) => s,
        }
    }
}

/// Grid steps a crossing vertex may move per unit of `1 / sin(angle)`.
const CROSSING_STEPS_PER_SIN: f64 = 2.0;
/// Cap on how far (in grid steps) a vertex is moved onto a crossing.
const CROSSING_MAX_STEPS: f64 = 64.0;
/// Segment-index candidates the snapper may visit per input vertex, summed
/// over all of a row's crossing lookups (see [`Snapper::visits_left`]), on top
/// of [`SNAP_BASE_VISITS`]. Dense stars use ~120 per vertex, parcels ~1.
const SNAP_VISITS_PER_VERTEX: usize = 128;
/// Visits every row may use regardless of size (a few seconds at most), so
/// small dense inputs stay exact: a 3k-vertex diagonal comb uses ~2.7M.
const SNAP_BASE_VISITS: usize = 1 << 23;

/// Euclidean distance from `c` to segment `l`.
fn point_segment_distance(c: Coord, l: Line) -> f64 {
    let d = l.delta();
    let len2 = d.x * d.x + d.y * d.y;
    let t = if len2 > 0.0 {
        (((c.x - l.start.x) * d.x + (c.y - l.start.y) * d.y) / len2).clamp(0.0, 1.0)
    } else {
        0.0
    };
    (l.start.x + t * d.x - c.x).hypot(l.start.y + t * d.y - c.y)
}

/// Makes overlay output vertices independent of i_overlay's grid.
///
/// i_overlay converts coordinates to integers with a power-of-two scale,
/// centred on the inputs' bounding box (`i_float::adapter::FloatPointAdapter`):
/// `2^(29 - ceil(log2(radius)))` in i_overlay 9 (the boolean ops here) and
/// `2^(29 - round(log2(half_extent)))` in 4.5 (geo's own ops, e.g.
/// `unary_union`, whose results are snapped too). `step` is the coarser of the
/// two, so it bounds either engine's grid. Every input vertex moves by up
/// to half a grid step — ~3 mm for a parcel intersected with a 60°-wide
/// region — and every crossing lands on the nearest grid point. Each output
/// vertex is replaced by:
/// 1. the nearest input vertex within two grid steps, else
/// 2. the nearest point where two input segments properly cross, computed as
///    GEOS computes it ([`proper_crossing`]), within the distance rounding can
///    move that crossing (it grows as the segments get closer to parallel),
///
/// and is left alone otherwise.
///
/// Crossing lookups share a per-row budget of segment-index candidates. On
/// dense inputs whose long thin segments have heavily overlapping boxes (e.g.
/// two 50k-vertex stars), every lookup meets hundreds of boxes and snapping
/// alone ran for minutes; once the budget is spent, the remaining vertices
/// keep i_overlay's grid coordinates (valid, within `CROSSING_MAX_STEPS` of
/// GEOS, but not bit-identical to it). The budget is a count, so results stay
/// deterministic, and it is far above what parcel-sized inputs use.
struct Snapper<'a> {
    /// One grid step (an upper bound on i_overlay's).
    step: f64,
    /// Radius for snapping to input vertices: two grid steps.
    tolerance: f64,
    /// Each operand's vertices, sorted by x.
    coords: [&'a [Coord]; 2],
    /// Each operand's segments, for crossing vertices.
    segs: [Option<SegSource<'a>>; 2],
    /// Segment-index candidates crossing lookups may still visit.
    visits_left: std::cell::Cell<usize>,
}

impl<'a> Snapper<'a> {
    /// `coords` must be sorted by x.
    fn new(
        ra: Option<Rect>,
        rb: Option<Rect>,
        coords: [&'a [Coord]; 2],
        segs: [Option<SegSource<'a>>; 2],
    ) -> Self {
        let rect = match (ra, rb) {
            (Some(ra), Some(rb)) => Some(Rect::new(
                Coord {
                    x: ra.min().x.min(rb.min().x),
                    y: ra.min().y.min(rb.min().y),
                },
                Coord {
                    x: ra.max().x.max(rb.max().x),
                    y: ra.max().y.max(rb.max().y),
                },
            )),
            (r, None) | (None, r) => r,
        };
        let half = rect.map_or(0.0, |r| r.width().max(r.height()) / 2.0);
        let step = if half.is_finite() && half > 0.0 {
            // i_float 5 (i_overlay 9) uses ceil(log2 radius), measuring from a
            // rounded centre that can make the radius a hair larger than
            // `half`; i_float 1.x (i_overlay 4.5) rounds log2, which is never
            // larger.
            let ceil = (half * (1.0 + 1e-12)).log2().ceil() as i32;
            2f64.powi(ceil - 29)
        } else {
            0.0
        };
        let n = coords[0].len() + coords[1].len();
        let budget = SNAP_BASE_VISITS.saturating_add(SNAP_VISITS_PER_VERTEX.saturating_mul(n));
        Self {
            step,
            tolerance: 2.0 * step,
            coords,
            segs,
            visits_left: std::cell::Cell::new(budget),
        }
    }

    fn snap_coord(&self, c: Coord) -> Coord {
        if self.step == 0.0 {
            return c;
        }
        self.nearest_vertex(c)
            .or_else(|| self.nearest_crossing(c))
            .unwrap_or(c)
    }

    fn nearest_vertex(&self, c: Coord) -> Option<Coord> {
        let tol = self.tolerance;
        let mut best: Option<(f64, Coord)> = None;
        for sorted in self.coords {
            let from = sorted.partition_point(|v| v.x < c.x - tol);
            for &cand in sorted[from..].iter().take_while(|v| v.x <= c.x + tol) {
                let d = (cand.x - c.x).hypot(cand.y - c.y);
                if d <= tol && best.is_none_or(|(bd, _)| d < bd) {
                    best = Some((d, cand));
                }
            }
        }
        best.map(|(_, cand)| cand)
    }

    /// The crossing of two input segments that `c` was rounded from, if any.
    fn nearest_crossing(&self, c: Coord) -> Option<Coord> {
        let reach = CROSSING_MAX_STEPS * self.step;
        let probe = Rect::new(
            Coord {
                x: c.x - reach,
                y: c.y - reach,
            },
            Coord {
                x: c.x + reach,
                y: c.y + reach,
            },
        );
        // A crossing accepted below lies within `reach` of `c` and on both of
        // its segments, so both pass within `reach` of `c`. The R-tree matches
        // bounding boxes, and a long diagonal segment's box covers points far
        // from the segment: on dense inputs thousands of such boxes met the
        // probe and the pair loop below went O(k^2) per vertex (on pbldg one
        // cut pair ran for hours). Dropping segments farther than `2 * reach`
        // (slack for rounding) removes only pairs that are never accepted, so
        // the result is unchanged.
        let mut left = self.visits_left.get();
        if left == 0 {
            return None;
        }
        let mut near: Vec<Line> = Vec::new();
        for s in self.segs.iter().flatten() {
            for l in s.get().near(probe) {
                if left == 0 {
                    // Out of budget mid-lookup: the candidates are incomplete,
                    // so this vertex is not snapped rather than snapped to a
                    // possibly wrong crossing.
                    self.visits_left.set(0);
                    return None;
                }
                left -= 1;
                if point_segment_distance(c, *l) <= 2.0 * reach {
                    near.push(*l);
                }
            }
        }
        self.visits_left.set(left);
        let mut best: Option<(f64, Coord)> = None;
        for (i, &p) in near.iter().enumerate() {
            for &q in &near[i + 1..] {
                let Some(x) = proper_crossing(p, q) else {
                    continue;
                };
                let d = (x.x - c.x).hypot(x.y - c.y);
                if best.is_some_and(|(bd, _)| d >= bd) {
                    continue;
                }
                // Rounding the endpoints by half a step moves the crossing by
                // up to ~1/sin(angle) steps along the other segment.
                let (dp, dq) = (p.delta(), q.delta());
                let sin = (dp.x * dq.y - dp.y * dq.x).abs() / (dp.x.hypot(dp.y) * dq.x.hypot(dq.y));
                let allowed =
                    (self.tolerance + CROSSING_STEPS_PER_SIN * self.step / sin).min(reach);
                if d <= allowed {
                    best = Some((d, x));
                }
            }
        }
        best.map(|(_, x)| x)
    }

    fn snap<G: MapCoords<f64, f64, Output = G>>(&self, g: G) -> G {
        g.map_coords(|c| self.snap_coord(c))
    }

    /// Snap an areal result. Input vertices move by at most two grid steps
    /// (~1e-9 of the inputs' extent) and crossings by at most
    /// `CROSSING_MAX_STEPS`, the scale of i_overlay's own rounding, so a full
    /// validity re-check (super-linear, ~30x the overlay itself on large
    /// polygons) is not run. A ring whose winding flips or area vanishes is the
    /// one cheap-to-detect failure; then that polygon keeps its grid result.
    fn snap_areal(&self, mp: MultiPolygon) -> MultiPolygon {
        let snapped = self.snap(mp.clone());
        // Shoelace relative to the ring's first vertex: with raw lon/lat
        // (~1e2) each term is ~1e4 and its rounding error (~1e-12) swamps the
        // area of a sliver, so the sign check would reject valid results.
        let twice_area = |r: &LineString| -> f64 {
            let Some(&o) = r.0.first() else { return 0.0 };
            r.lines()
                .map(|l| (l.start - o).x * (l.end - o).y - (l.end - o).x * (l.start - o).y)
                .sum()
        };
        // Checked per polygon, so one bad part does not leave the others on the grid.
        let polygons = mp
            .into_iter()
            .zip(snapped)
            .map(|(raw, new)| {
                let ok = std::iter::once((raw.exterior(), new.exterior()))
                    .chain(raw.interiors().iter().zip(new.interiors()))
                    .all(|(r, n)| {
                        let (ra, na) = (twice_area(r), twice_area(n));
                        na != 0.0 && ra.signum() == na.signum()
                    });
                if ok { new } else { raw }
            })
            .collect();
        MultiPolygon::new(polygons)
    }
}

#[cfg(test)]
mod tests {
    use geo::{Area, Polygon, polygon, wkt};

    use super::*;

    fn run(a: Geometry, b: Geometry, op: OverlayOp) -> Geometry {
        overlay(&Prepared::new(a), &Prepared::new(b), op).unwrap()
    }

    #[test]
    fn point_segment_distance_uses_the_segment_not_its_box() {
        let diagonal = Line::new(Coord { x: 0.0, y: 0.0 }, Coord { x: 10.0, y: 10.0 });
        // Inside the segment's bounding box but far from the segment itself.
        assert!((point_segment_distance(Coord { x: 0.0, y: 10.0 }, diagonal) - 50f64.sqrt()).abs() < 1e-12);
        assert_eq!(point_segment_distance(Coord { x: 5.0, y: 5.0 }, diagonal), 0.0);
        // Past an end: distance to that end.
        assert_eq!(point_segment_distance(Coord { x: 13.0, y: 14.0 }, diagonal), 5.0);
        let point = Line::new(Coord { x: 1.0, y: 1.0 }, Coord { x: 1.0, y: 1.0 });
        assert_eq!(point_segment_distance(Coord { x: 4.0, y: 5.0 }, point), 5.0);
    }

    /// Deterministic xorshift in [lo, hi).
    fn rng(mut seed: u64) -> impl FnMut(f64, f64) -> f64 {
        move |lo, hi| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            lo + (hi - lo) * ((seed >> 11) as f64 / (1u64 << 53) as f64)
        }
    }

    /// The pre-optimisation `is_shared`: an R-tree query per piece.
    fn shared_by_full_query(line: Line, other: &Segs) -> bool {
        other.near(line.bounding_rect()).any(|o| {
            matches!(
                line_intersection(line, *o),
                Some(LineIntersection::Collinear { intersection })
                    if (intersection.start == line.start && intersection.end == line.end)
                        || (intersection.start == line.end && intersection.end == line.start)
            )
        })
    }

    /// Noding marks a piece shared exactly when the full R-tree query did,
    /// on integer-grid lines where collinear overlaps and touches are common.
    #[test]
    fn noded_shared_flags_match_full_query() {
        let mut rnd = rng(0xD1B5_4A32_D192_ED03);
        let grid_line = |rnd: &mut dyn FnMut(f64, f64) -> f64| {
            let n = 2 + rnd(0.0, 5.0) as usize;
            let mut c: Vec<Coord> = (0..n)
                .map(|_| Coord {
                    x: rnd(0.0, 7.0).floor(),
                    y: rnd(0.0, 7.0).floor(),
                })
                .collect();
            c.dedup();
            LineString::new(c)
        };
        let (mut pieces, mut shared) = (0, 0);
        for _ in 0..3000 {
            let a: Vec<LineString> = (0..3).map(|_| grid_line(&mut rnd)).collect();
            let b: Vec<LineString> = (0..3).map(|_| grid_line(&mut rnd)).collect();
            let sb = segments(&b);
            for piece in node(&a, &sb).lines.iter().flatten() {
                pieces += 1;
                shared += usize::from(piece.shared);
                assert_eq!(
                    piece.shared,
                    shared_by_full_query(piece.line, &sb),
                    "{:?} vs {b:?}",
                    piece.line
                );
            }
        }
        assert!(shared > 50 && shared < pieces, "{shared} of {pieces}");
    }

    /// `boundary_touches` returns exactly the parts of `a`'s boundary lying on
    /// `b`'s: every returned edge lies on both, and their total length is the
    /// brute-force collinear overlap of the two boundaries.
    #[test]
    fn boundary_touches_edges_are_exactly_the_shared_boundary() {
        use geo::{Euclidean, Length};
        let mut rnd = rng(0x9E37_79B9_7F4A_7C15);
        let grid_rect = |rnd: &mut dyn FnMut(f64, f64) -> f64| {
            let (x0, y0) = (rnd(0.0, 6.0).floor(), rnd(0.0, 6.0).floor());
            let (w, h) = (1.0 + rnd(0.0, 4.0).floor(), 1.0 + rnd(0.0, 4.0).floor());
            Polygon::new(
                LineString::from(vec![
                    (x0, y0),
                    (x0 + w, y0),
                    (x0 + w, y0 + h),
                    (x0, y0 + h),
                    (x0, y0),
                ]),
                vec![],
            )
        };
        let rings = |m: &MultiPolygon| -> Vec<Line> {
            m.iter().flat_map(|p| p.exterior().lines()).collect()
        };
        let mut with_shared = 0;
        for _ in 0..600 {
            let a = MultiPolygon::new(vec![grid_rect(&mut rnd)]);
            let b = MultiPolygon::new(vec![grid_rect(&mut rnd)]);
            let (lines, _) = boundary_touches(&a, &b);
            let (ra, rb) = (rings(&a), rings(&b));
            let lies_on = |l: Line, set: &[Line]| {
                set.iter().any(|s| {
                    matches!(
                        line_intersection(l, *s),
                        Some(LineIntersection::Collinear { intersection })
                            if Euclidean.length(&intersection) == Euclidean.length(&l)
                    )
                })
            };
            let mut got = 0.0;
            for ls in &lines {
                for l in ls.lines() {
                    assert!(lies_on(l, &ra) && lies_on(l, &rb), "{l:?}: {a:?} vs {b:?}");
                    got += Euclidean.length(&l);
                }
            }
            let want: f64 = ra
                .iter()
                .flat_map(|x| rb.iter().map(move |y| (*x, *y)))
                .filter_map(|(x, y)| match line_intersection(x, y) {
                    Some(LineIntersection::Collinear { intersection }) => {
                        Some(Euclidean.length(&intersection))
                    }
                    _ => None,
                })
                .sum();
            assert_eq!(got, want, "{a:?} vs {b:?}");
            with_shared += usize::from(want > 0.0);
        }
        assert!(with_shared > 30, "{with_shared}");
    }

    #[test]
    fn crossing_snap_respects_the_visit_budget() {
        let p = Line::new(Coord { x: 0.0, y: 0.0 }, Coord { x: 1.0, y: 1.0 });
        let q = Line::new(Coord { x: 0.0, y: 1.0 }, Coord { x: 1.0, y: 0.3 });
        let segs = segments(&[
            LineString::new(vec![p.start, p.end]),
            LineString::new(vec![q.start, q.end]),
        ]);
        let mut coords = vec![p.start, p.end, q.start, q.end];
        coords.sort_by(|a, b| a.x.total_cmp(&b.x));
        let rect = Rect::new(Coord { x: 0.0, y: 0.0 }, Coord { x: 1.0, y: 1.0 });
        let snap = Snapper::new(
            Some(rect),
            None,
            [&coords, &[]],
            [Some(SegSource::Ready(&segs)), None],
        );
        let x = crate::crossing::proper_crossing(p, q).unwrap();
        // As if i_overlay rounded the crossing one grid step off.
        let c = Coord {
            x: x.x + snap.step,
            y: x.y,
        };
        assert_eq!(snap.snap_coord(c), x);
        // Fewer visits left than the two candidates: the lookup is incomplete,
        // so the vertex is not snapped at all, and the budget is spent.
        snap.visits_left.set(1);
        assert_eq!(snap.snap_coord(c), c);
        assert_eq!(snap.visits_left.get(), 0);
        assert_eq!(snap.snap_coord(c), c);
    }

    #[test]
    fn interior_index_matches_intersects_off_the_boundary() {
        use geo::Intersects;
        let areas: MultiPolygon = wkt! {
            MULTIPOLYGON(
                ((0. 0.,10. 0.,10. 10.,0. 10.,0. 0.),(2. 2.,8. 2.,8. 8.,2. 8.,2. 2.)),
                ((4. 4.,6. 4.,5. 6.,4. 4.)),
                ((12. 0.,20. 3.,14. 9.,12. 0.))
            )
        };
        let index = InteriorIndex::new(&areas);
        let mut seed = 0x2545_F491_4F6C_DD1Du64;
        let mut rnd = |lo: f64, hi: f64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            lo + (hi - lo) * ((seed >> 11) as f64 / (1u64 << 53) as f64)
        };
        let mut points: Vec<Coord> = (0..5000)
            .map(|_| Coord {
                x: rnd(-2.0, 22.0),
                y: rnd(-2.0, 12.0),
            })
            .collect();
        // Rays through vertices exercise the half-open rule.
        for y in [0.0, 2.0, 3.0, 4.0, 6.0, 8.0, 9.0, 10.0] {
            points.extend((0..50).map(|_| Coord {
                x: rnd(-2.0, 22.0),
                y,
            }));
        }
        let mut checked = 0;
        for p in points {
            let on_ring = areas
                .iter()
                .flat_map(|q| std::iter::once(q.exterior()).chain(q.interiors()))
                .any(|r| r.intersects(&p));
            if on_ring {
                continue;
            }
            checked += 1;
            assert_eq!(index.contains_interior(p), areas.intersects(&p), "{p:?}");
        }
        assert!(checked > 5000);
    }

    #[test]
    fn snapper_step_is_i_overlays_grid_step() {
        // Half-extents with log2 fractions on both sides of .5, above and below 1.
        for half in [0.0087, 0.3, 1.7, 5.1, 18.4, 25.0, 40.0, 100.0] {
            let a: Polygon = polygon![
                (x: 0.0, y: 0.0), (x: 2.0 * half, y: 0.0),
                (x: 2.0 * half, y: 1.3123456789 * half), (x: 0.0, y: 1.3123456789 * half),
            ];
            let b: Polygon = polygon![
                (x: 0.1234567891 * half, y: 0.3333333 * half),
                (x: 1.7123456 * half, y: 0.77777777 * half),
                (x: half + 0.017 * half, y: 2.0 * half),
            ];
            let (a, b) = (MultiPolygon::new(vec![a]), MultiPolygon::new(vec![b]));
            let out = boolean_op(&a, &b, OverlayOp::Intersection);
            let rect = Rect::new(
                Coord { x: 0.0, y: 0.0 },
                Coord {
                    x: 2.0 * half,
                    y: 2.0 * half,
                },
            );
            let step = Snapper::new(Some(rect), None, [&[], &[]], [None, None]).step;
            let on_grid = |step: f64| {
                out.iter().flat_map(|p| p.exterior().0.iter()).all(|c| {
                    [c.x - half, c.y - half].iter().all(|d| {
                        let q = d / step;
                        (q - q.round()).abs() < 1e-3
                    })
                })
            };
            assert!(on_grid(step), "half {half}: output is off the step grid");
            // A step twice as coarse would make the output off-grid, so `step` is
            // i_overlay's step and not a finer one.
            assert!(
                !on_grid(2.0 * step),
                "half {half}: step is finer than i_overlay's"
            );
        }
    }

    #[test]
    fn intersection_keeps_input_vertices_exact() {
        let parcel: Polygon = polygon![
            (x: -77.03, y: 38.90), (x: -77.02994, y: 38.90),
            (x: -77.02994, y: 38.90006), (x: -77.03, y: 38.90006),
        ];
        let region: Polygon = polygon![
            (x: -100.0, y: 10.0), (x: -40.0, y: 10.0), (x: -40.0, y: 60.0), (x: -100.0, y: 60.0),
        ];
        let out = run(
            Geometry::Polygon(parcel.clone()),
            Geometry::Polygon(region),
            OverlayOp::Intersection,
        );
        let Geometry::Polygon(p) = out else {
            panic!("expected a single Polygon")
        };
        let mut got: Vec<_> = p.exterior().0.iter().map(|c| (c.x, c.y)).collect();
        let mut want: Vec<_> = parcel.exterior().0.iter().map(|c| (c.x, c.y)).collect();
        got.sort_by(|a, b| a.partial_cmp(b).unwrap());
        want.sort_by(|a, b| a.partial_cmp(b).unwrap());
        got.dedup();
        want.dedup();
        assert_eq!(got, want);
        assert_eq!(p.unsigned_area(), parcel.unsigned_area());
    }

    fn lines(g: Geometry) -> Vec<Vec<(f64, f64)>> {
        let mut v: Vec<Vec<(f64, f64)>> = match g {
            Geometry::LineString(ls) => vec![ls],
            Geometry::MultiLineString(m) => m.0,
            Geometry::GeometryCollection(gc) if gc.0.is_empty() => vec![],
            other => panic!("expected lines, got {other:?}"),
        }
        .into_iter()
        .map(|ls| ls.0.into_iter().map(|c| (c.x, c.y)).collect())
        .collect();
        v.sort_by(|a, b| a.partial_cmp(b).unwrap());
        v
    }

    #[test]
    fn line_difference_subtracts_shared_part_and_splits_at_crossing() {
        let a: Geometry = wkt! { LINESTRING(0. 0.,10. 0.) }.into();
        let shared: Geometry = wkt! { LINESTRING(2. 0.,4. 0.) }.into();
        assert_eq!(
            lines(run(a.clone(), shared, OverlayOp::Difference)),
            vec![vec![(0., 0.), (2., 0.)], vec![(4., 0.), (10., 0.)]]
        );
        let crossing: Geometry = wkt! { LINESTRING(5. -1.,5. 1.) }.into();
        assert_eq!(
            lines(run(a.clone(), crossing, OverlayOp::Difference)),
            vec![vec![(0., 0.), (5., 0.)], vec![(5., 0.), (10., 0.)]]
        );
        assert_eq!(
            lines(run(a.clone(), a, OverlayOp::SymDifference)),
            Vec::<Vec<(f64, f64)>>::new()
        );
    }

    #[test]
    fn line_intersection_splits_shared_run_at_vertices_like_geos() {
        let a: Geometry = wkt! { LINESTRING(0. 0.,5. 0.,10. 0.) }.into();
        let b: Geometry = wkt! { LINESTRING(1. 0.,9. 0.) }.into();
        assert_eq!(
            lines(run(a, b, OverlayOp::Intersection)),
            vec![vec![(1., 0.), (5., 0.)], vec![(5., 0.), (9., 0.)]]
        );
    }

    #[test]
    fn fast_path_matches_full_overlay() {
        use geo::Area;
        // A 200-gon (indexed) with a square hole, and small squares inside it,
        // outside it, and inside its hole.
        let ring: Vec<Coord> = (0..=200)
            .map(|i| {
                let t = std::f64::consts::TAU * f64::from(i % 200) / 200.0;
                Coord {
                    x: 10.0 * t.cos(),
                    y: 10.0 * t.sin(),
                }
            })
            .collect();
        let hole: LineString = wkt! { LINESTRING(-2. -2.,2. -2.,2. 2.,-2. 2.,-2. -2.) };
        let big = Geometry::Polygon(Polygon::new(LineString::new(ring), vec![hole]));
        let squares: [Geometry; 3] = [
            wkt! { POLYGON((5. 0.,6. 0.,6. 1.,5. 1.,5. 0.)) }.into(),
            wkt! { POLYGON((20. 0.,21. 0.,21. 1.,20. 1.,20. 0.)) }.into(),
            wkt! { POLYGON((0. 0.,1. 0.,1. 1.,0. 1.,0. 0.)) }.into(),
        ];
        let ops = [
            OverlayOp::Union,
            OverlayOp::Intersection,
            OverlayOp::Difference,
            OverlayOp::SymDifference,
        ];
        for small in squares {
            for (x, y) in [(big.clone(), small.clone()), (small.clone(), big.clone())] {
                for op in ops {
                    let (px, py) = (Prepared::new(x.clone()), Prepared::new(y.clone()));
                    assert!(placement(&px, &py).or(placement(&py, &px)).is_some());
                    let fast = overlay(&px, &py, op).unwrap();
                    let (mut sx, mut sy) = (Prepared::new(x.clone()), Prepared::new(y.clone()));
                    sx.rings = None;
                    sy.rings = None;
                    let slow = overlay(&sx, &sy, op).unwrap();
                    assert!(
                        (fast.unsigned_area() - slow.unsigned_area()).abs() < 1e-9,
                        "{op:?}: fast {} vs full {}",
                        fast.unsigned_area(),
                        slow.unsigned_area()
                    );
                }
            }
        }
    }

    #[test]
    fn touching_polygons_intersect_in_shared_boundary() {
        let a: Geometry = wkt! { POLYGON((0. 0.,1. 0.,1. 1.,0. 1.,0. 0.)) }.into();
        let edge: Geometry = wkt! { POLYGON((1. 0.,2. 0.,2. 1.,1. 1.,1. 0.)) }.into();
        assert_eq!(
            lines(run(a.clone(), edge, OverlayOp::Intersection)),
            vec![vec![(1., 0.), (1., 1.)]]
        );
        let corner: Geometry = wkt! { POLYGON((1. 1.,2. 1.,2. 2.,1. 2.,1. 1.)) }.into();
        assert_eq!(
            run(a.clone(), corner, OverlayOp::Intersection),
            Geometry::Point(Point::new(1., 1.))
        );
        // Overlapping polygons: boundary crossings are absorbed into the area.
        let overlap: Geometry = wkt! { POLYGON((0.5 0.5,2. 0.5,2. 2.,0.5 2.,0.5 0.5)) }.into();
        assert!(matches!(
            run(a, overlap, OverlayOp::Intersection),
            Geometry::Polygon(_)
        ));
    }

    #[test]
    fn line_union_is_noded_and_dissolved() {
        let a: Geometry = wkt! { LINESTRING(0. 0.,10. 0.) }.into();
        let b: Geometry = wkt! { LINESTRING(5. -5.,5. 5.) }.into();
        assert_eq!(
            lines(run(a.clone(), b, OverlayOp::Union)),
            vec![
                vec![(0., 0.), (5., 0.)],
                vec![(5., -5.), (5., 0.)],
                vec![(5., 0.), (5., 5.)],
                vec![(5., 0.), (10., 0.)],
            ]
        );
        assert_eq!(
            lines(run(a.clone(), a, OverlayOp::Union)),
            vec![vec![(0., 0.), (10., 0.)]]
        );
    }

    /// Sorted, deduplicated vertex bit patterns of an areal result.
    fn vertex_bits(g: &Geometry) -> Vec<(u64, u64)> {
        let mut v: Vec<(u64, u64)> = g.coords_iter().map(bits).collect();
        v.sort_unstable();
        v.dedup();
        v
    }

    fn wkt_geom(w: &str) -> Geometry {
        use std::str::FromStr;
        wkt::Wkt::<f64>::from_str(w).unwrap().try_into().unwrap()
    }

    /// New vertices where an edge of one input crosses an edge of the other are
    /// exact (GEOS gives the same coordinates), whatever grid i_overlay used.
    #[test]
    fn crossing_vertices_are_exact_and_grid_independent() {
        let p2 = wkt_geom(
            "POLYGON((-77.008 38.900,-77.007 38.900,-77.007 38.901,-77.008 38.901,-77.008 38.900))",
        );
        let p3 = wkt_geom(
            "POLYGON((-77.007 38.900,-77.006 38.900,-77.006 38.901,-77.007 38.901,-77.007 38.900))",
        );
        let straddle = wkt_geom(
            "POLYGON((-77.0073 38.9004,-77.0067 38.9004,-77.0067 38.9006,-77.0073 38.9006,-77.0073 38.9004))",
        );
        let overlap_x = wkt_geom(
            "POLYGON((-77.0075 38.9001,-77.0065 38.9001,-77.0065 38.9003,-77.0075 38.9003,-77.0075 38.9001))",
        );
        let overlap_y = wkt_geom(
            "POLYGON((-77.0075 38.9001,-77.0068 38.9001,-77.0068 38.9003,-77.0075 38.9003,-77.0075 38.9001))",
        );
        let rect = |x0: f64, y0: f64, x1: f64, y1: f64| {
            let r: Geometry = Rect::new(Coord { x: x0, y: y0 }, Coord { x: x1, y: y1 })
                .to_polygon()
                .into();
            vertex_bits(&r)
        };
        let cases = [
            (&straddle, &p2, rect(-77.0073, 38.9004, -77.007, 38.9006)),
            (&straddle, &p3, rect(-77.007, 38.9004, -77.0067, 38.9006)),
            (&overlap_x, &p2, rect(-77.0075, 38.9001, -77.007, 38.9003)),
            (&overlap_y, &p2, rect(-77.0075, 38.9001, -77.007, 38.9003)),
        ];
        for (a, b, want) in cases {
            for (x, y) in [(a, b), (b, a)] {
                let out = run(x.clone(), y.clone(), OverlayOp::Intersection);
                assert_eq!(vertex_bits(&out), want, "{out:?}");
            }
        }
        // Difference and union cut at the same crossings.
        let diff = run(p2.clone(), overlap_x.clone(), OverlayOp::Difference);
        assert!(
            vertex_bits(&diff).contains(&bits(Coord {
                x: -77.007,
                y: 38.9003
            })),
            "{diff:?}"
        );
        let union = run(straddle.clone(), p2.clone(), OverlayOp::Union);
        assert!(
            vertex_bits(&union).contains(&bits(Coord {
                x: -77.007,
                y: 38.9004
            })),
            "{union:?}"
        );
    }
}

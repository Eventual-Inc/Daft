use daft_core::prelude::*;
use daft_dsl::{binary_op, lit, resolved_col, ExprRef};
use daft_core::prelude::Operator;
use daft_recordbatch::RecordBatch;
use std::collections::HashMap;
fn main(){
 let arg=std::env::args().nth(1).unwrap_or_else(||"all".into());
 let cases:Vec<(&str,fn()->u64)>=vec![("ex01",ex01),("ex02",ex02),("ex03",ex03),("ex04",ex04),("ex05",ex05),("ex06",ex06),("ex07",ex07),("ex08",ex08),("ex09",ex09),("ex10",ex10)];
 for (n,f) in &cases{ if arg=="all"||arg==*n{ println!("{} checksum={}",n,f()); } }
 println!("RUST_EXAMPLES_DONE arg={}",arg);
}
fn s(name:&str,v:Vec<i64>)->Series{ Int64Array::from_vec(name,v).into_series() }
fn sf(name:&str,v:Vec<f64>)->Series{ Float64Array::from_vec(name,v).into_series() }
fn ex01()->u64{ let lens=vec![13i64,8,11,9,10]; let b=RecordBatch::from_nonempty_columns(vec![s("lengths",lens)]).unwrap(); b.get_column(0).sum(None).unwrap().i64().unwrap().iter().flatten().next().unwrap() as u64 }
fn ex02()->u64{ let nb=s("nbytes",vec![311164928i64,2048,1024]); let a=nb.argsort(false,false).unwrap(); a.iter().flatten().next().unwrap() }
fn ex03()->u64{ let mut sc=vec![0.0f64;200]; sc[7]=0.9999468; let ser=sf("score",sc); ser.argsort(true,false).unwrap().iter().flatten().next().unwrap() }
fn ex04()->u64{ let v:Vec<f64>=(0..1000).map(|i|(i as f64*0.01)+((i as f64/50.0).sin()*10.0)).collect(); let ser=sf("value",v); let m=ser.mean(None).unwrap().f64().unwrap().iter().flatten().next().unwrap(); (m*1e6) as u64 }
fn ex05()->u64{ let mut idx:HashMap<i64,usize>=HashMap::new(); for i in 0..300i64{ idx.insert(i%200,1); } let mut c=0u64; for i in 0..500i64{ if idx.contains_key(&(i%200)){c+=1;} } c }
fn ex06()->u64{ let b=RecordBatch::from_nonempty_columns(vec![s("a",(0..4000).collect()),sf("b",(0..4000).map(|i|i as f64*0.25).collect())]).unwrap(); let bytes=b.to_ipc_stream().unwrap(); let rt=RecordBatch::from_ipc_stream(&bytes).unwrap(); rt.len() as u64 }
fn ex07()->u64{ let b=RecordBatch::from_nonempty_columns(vec![s("x",(1..=8).collect())]).unwrap();
 let e:ExprRef=binary_op(Operator::Gt, binary_op(Operator::Plus, binary_op(Operator::Multiply, resolved_col("x"), lit(2i64)), lit(1i64)), lit(5i64));
 use daft_dsl::expr::bound_expr::BoundExpr; let bound=BoundExpr::try_new(e,&b.schema).unwrap();
 let out=b.eval_expression(&bound).unwrap(); out.bool().unwrap().iter().filter(|x| *x==Some(true)).count() as u64 }
fn ex08()->u64{ let ids=vec![323i64,323,42,42,7]; let mut m:HashMap<i64,u64>=HashMap::new(); for id in ids{m.entry(id).and_modify(|c|*c+=1).or_insert(1);} *m.values().max().unwrap() }
fn ex09()->u64{ let row=sf("emb0",vec![0.001,-0.002,0.003]); let m=row.mean(None).unwrap().f64().unwrap().iter().flatten().next().unwrap(); (m*1e9) as u64 }
fn ex10()->u64{ let mut keys:Vec<i64>=(0..8000).map(|i| if i%97==0{999999}else{(i as i64*31)%50000}).collect(); keys.sort(); assert!(keys.windows(2).all(|w|w[0]<=w[1])); keys.len() as u64 }

mod bench;
mod feldera;
mod incremental;
mod model;
mod naive;
mod storage;
mod workload;

use model::*;
use serde::Deserialize;
use serde_json::json;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::time::Instant;
use storage::ZSet;

#[derive(Deserialize)]
struct Batch {
    changes: Vec<Change>,
    expected: Vec<(i64, i64)>,
}

fn trace(path: &str) -> Result<impl Iterator<Item = Result<Batch, Error>>, Error> {
    Ok(BufReader::new(File::open(path)?).lines().map(|line| Ok(serde_json::from_str(&line?)?)))
}

fn sorted_rows(view: ZSet<GroupRow>) -> Result<Vec<(i64, i64)>, Error> {
    let mut rows = Vec::with_capacity(view.0.len());
    for (row, weight) in view.0 {
        if weight != 1 {
            return Err(format!("group {row:?} has output weight {weight}").into());
        }
        rows.push((row.x, row.count));
    }
    rows.sort_unstable();
    Ok(rows)
}

fn check(path: &str) -> Result<(), Error> {
    let mut engines: [(&str, Box<dyn Engine>); 3] = [
        ("feldera", Box::new(feldera::FelderaEngine::new("sql/01.sql")?)),
        ("naive", Box::new(naive::NaiveEngine::default())),
        ("incremental", Box::new(incremental::IncrementalEngine::default())),
    ];
    let mut batches = trace(path)?.peekable();
    batches.peek().ok_or("missing initial tables")?;
    for (i, batch) in batches.enumerate() {
        let batch = batch?;
        let mut output = json!({"batch": i, "expected": batch.expected});
        let mut matched = true;
        for (name, engine) in &mut engines {
            engine.update(&batch.changes)?;
            let rows = sorted_rows(engine.view())?;
            matched &= rows == batch.expected;
            output[*name] = json!(rows);
        }
        println!("{output}");
        if !matched {
            return Err(format!("view mismatch after batch {i}").into());
        }
    }
    Ok(())
}

fn history(keys: usize) -> Result<(), Error> {
    use DataChangeEvent::{Delete, Insert};
    let pair = |id, insert| {
        let left = T1Row { id1: id, x: id + 7, a: 21 };
        let right = T2Row { id2: id, b: 51 };
        [Change::T1(if insert { Insert(left) } else { Delete(left) }), Change::T2(if insert { Insert(right) } else { Delete(right) })]
    };
    let probe = pair(0, true);
    let mut engine = incremental::IncrementalEngine::default();
    engine.update(&probe)?;
    for insert in [true, false] {
        for id in 1..=keys {
            engine.update(&pair(id as i64, insert))?;
        }
    }
    let before = sorted_rows(engine.view())?;
    let entries = engine.entries();
    let rss = engine.rss()?;
    let start = Instant::now();
    engine.update(&probe)?;
    let after = std::hint::black_box(engine.view());
    let elapsed = start.elapsed().as_nanos();
    let after = sorted_rows(after)?;
    println!("{}", json!({"churn_keys":keys, "before":before, "left_keys":entries[0], "left_entries":entries[1], "right_keys":entries[2], "groups":entries[3], "rss_before_bytes":rss, "probe_elapsed_ns":elapsed, "after":after}));
    if before != [(7, 1)] || entries != [1; 4] || after != [(7, 4)] {
        return Err("history check failed".into());
    }
    Ok(())
}

fn main() -> Result<(), Error> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let words: Vec<_> = args.iter().map(String::as_str).collect();
    match words.as_slice() {
        [] | ["check"] => check("nis/cp2/fixture.jsonl"),
        ["check", path] => check(path),
        ["check", "history", keys] => history(keys.parse()?),
        ["generate"] => workload::generate(),
        ["summary", path] => bench::summary(path),
        ["bench", name, path, every, repeats] => bench::bench(name, path, every.parse()?, repeats.parse()?),
        [mode @ ("_time" | "_rss"), name, path, every] => bench::replay(name, path, every.parse()?, *mode == "_rss"),
        _ => Err("usage: dbsp generate | check [TRACE] | check history CHURN_KEYS | bench ENGINE TRACE BATCHES_PER_VIEW REPEATS | summary CSV".into()),
    }
}

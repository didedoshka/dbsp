use crate::model::*;
use rand::{RngExt, SeedableRng, rngs::SmallRng, seq::SliceRandom};
use serde_json::json;
use std::collections::BTreeMap;

fn event<T: Clone>(live: &mut Vec<T>, new: Option<T>, rng: &mut SmallRng) -> DataChangeEvent<T> {
    match new {
        Some(row) => {
            live.push(row.clone());
            DataChangeEvent::Insert(row)
        }
        None => DataChangeEvent::Delete(live.swap_remove(rng.random_range(0..live.len()))),
    }
}

pub fn generate() -> Result<(), Error> {
    const SEED: u64 = 20261202;
    const ROWS: usize = 128;
    const KEYS: i64 = 32;
    const GROUPS: i64 = 8;
    const BATCHES: usize = 16;
    const BATCH_SIZE: usize = 8;
    let mut rng = SmallRng::seed_from_u64(SEED);
    let mut deletes: Vec<_> = (0..BATCHES * BATCH_SIZE).map(|i| i % 4 == 0).collect();
    deletes.shuffle(&mut rng);
    let (mut left, mut right) = (Vec::new(), Vec::new());
    for batch in 0..=BATCHES {
        let mut changes = Vec::new();
        let initial = batch == 0;
        for i in 0..if initial { 2 * ROWS } else { BATCH_SIZE } {
            let insert = initial || !deletes[(batch - 1) * BATCH_SIZE + i];
            let passing = i64::from(if initial { i % 2 == 0 } else { rng.random() });
            let on_left = if initial { i < ROWS } else { rng.random() };
            changes.push(if on_left {
                let row = insert.then(|| T1Row { id1: rng.random_range(0..KEYS), x: rng.random_range(0..GROUPS), a: 20 + passing });
                Change::T1(event(&mut left, row, &mut rng))
            } else {
                let row = insert.then(|| T2Row { id2: rng.random_range(0..KEYS), b: 50 + passing });
                Change::T2(event(&mut right, row, &mut rng))
            });
        }
        let mut counts = BTreeMap::<i64, i64>::new();
        for l in &left {
            for r in &right {
                if l.a > 20 && r.b > 50 && l.id1 == r.id2 {
                    *counts.entry(l.x).or_default() += 1;
                }
            }
        }
        let mut line = json!({"changes": changes, "expected": counts.into_iter().collect::<Vec<_>>()});
        if initial {
            line["config"] = json!({"seed": SEED, "rows": ROWS, "keys": KEYS, "groups": GROUPS, "batches": BATCHES, "batch_size": BATCH_SIZE, "pass_rate": 0.5, "delete_rate": 0.25});
        }
        println!("{line}");
    }
    Ok(())
}

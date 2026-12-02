use crate::model::*;
use crate::storage::*;
use DataChangeEvent::{Delete, Insert};

#[derive(Default)]
pub struct IncrementalEngine {
    left: Indexed<i64, i64>,
    right: ZSet<i64>,
    counts: ZSet<i64>,
}

impl IncrementalEngine {
    pub fn entries(&self) -> [usize; 4] {
        [self.left.0.len(), self.left.0.values().map(|rows| rows.0.len()).sum(), self.right.0.len(), self.counts.0.len()]
    }
}

impl Engine for IncrementalEngine {
    fn update(&mut self, batch: &[Change]) -> Result<(), Error> {
        let mut right_delta = ZSet::default();
        for change in batch {
            match change {
                Change::T1(event) => {
                    let (row, weight) = match event { Insert(row) => (row, 1), Delete(row) => (row, -1) };
                    if row.a > 20 {
                        if let Some(matches) = self.right.0.get(&row.id1) {
                            self.counts.update(row.x, weight * matches);
                        }
                        self.left.update(row.id1, row.x, weight);
                    }
                }
                Change::T2(event) => {
                    let (row, weight) = match event { Insert(row) => (row, 1), Delete(row) => (row, -1) };
                    if row.b > 50 {
                        right_delta.update(row.id2, weight);
                    }
                }
            }
        }
        for (id, delta) in right_delta.0 {
            if let Some(groups) = self.left.0.get(&id) {
                for (&x, &count) in &groups.0 {
                    self.counts.update(x, count * delta);
                }
            }
            self.right.update(id, delta);
        }
        Ok(())
    }

    fn view(&self) -> ZSet<GroupRow> {
        grouped_view(&self.counts)
    }
}

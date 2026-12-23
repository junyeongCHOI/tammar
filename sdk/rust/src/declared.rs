use super::*;
use std::collections::HashMap;

const CHECK: Duration = Duration::from_secs(5);

/// Consumer groups that this client created. A data loss also removes the store's birth mark,
/// which tells a lost group from a deleted one.
#[derive(Default)]
pub(crate) struct Declared {
    groups: HashMap<(String, String), Value>,
    born: Option<String>,
    checked: Option<(Instant, bool)>,
    restored: Option<Instant>,
}
/// Runs `e:born` or `e:create`.
type Run<'a> = &'a mut dyn FnMut(&str, Value) -> Result<Option<String>>;

pub(crate) fn edits_group(op: &str) -> bool {
    matches!(
        op,
        "e:create" | "e:filters" | "e:rate" | "e:pause" | "g:deleteConsumer"
    )
}

/// Whether Valkey refused a call because its consumer group is missing. Nothing was written.
pub(crate) fn missing(error: &(dyn std::error::Error + Send + Sync + 'static)) -> bool {
    let text = error.to_string();
    [
        "unknown consumer group",
        "no subscriber for event type",
        "required consumer group missing or not subscribed",
    ]
    .iter()
    .any(|part| text.contains(part))
}

impl Declared {
    /// Remember a successful edit.
    pub fn note(&mut self, op: &str, p: &Value, run: Run) {
        let part = |key: &str| p[key].as_str().unwrap_or_default().to_owned();
        let id = (part("lane"), part("name"));
        match op {
            "e:create" => {
                self.groups.insert(id, p["config"].clone());
                if self.born.is_none() {
                    // Without a mark, a missing group counts as deleted.
                    self.born = run("e:born", json!({})).unwrap_or_default();
                }
            }
            "g:deleteConsumer" => {
                self.groups.remove(&id);
            }
            _ => {
                if let Some(config) = self.groups.get_mut(&id) {
                    for key in ["filters", "capacity", "seconds", "paused"] {
                        if let Some(value) = p.get(key) {
                            config[key] = value.clone();
                        }
                    }
                }
            }
        }
    }

    /// Whether to send a call again that was refused at `since`.
    pub fn recover(&mut self, since: Instant, run: Run) -> bool {
        if self.groups.is_empty() {
            return false;
        }
        match self.checked {
            // Another call checked during the wait for the lock.
            Some((at, again)) if at > since => again,
            _ => self.check(run).unwrap_or(false),
        }
    }

    /// Dispatch reads report no missing group, so an idle one looks for a data loss now and then.
    pub fn idle(&mut self, run: Run) -> Result<()> {
        if !self.groups.is_empty() && self.checked.is_none_or(|(at, _)| at.elapsed() >= CHECK) {
            self.check(run)?;
        }
        Ok(())
    }

    fn check(&mut self, run: Run) -> Result<bool> {
        let born = run("e:born", json!({}))?;
        if self.born.is_some() && self.born != born {
            for ((lane, name), config) in &self.groups {
                let created = run("e:create", json!({"lane":lane,"name":name,"config":config}));
                // Another client recreated it with settings of its own.
                if let Err(error) = created {
                    if !error.to_string().contains("already has") {
                        return Err(error);
                    }
                }
            }
            self.born = run("e:born", json!({}))?;
            self.restored = Some(Instant::now());
        }
        let again = self.restored.is_some_and(|at| at.elapsed() < CHECK);
        self.checked = Some((Instant::now(), again));
        Ok(again)
    }
}

//! How many runs work at once (`runs_at_once`, ofr's choice).
//!
//! A run takes a place while it prepares its sandbox or takes a turn, and
//! gives it back when that ends, so a run that waits for a person holds none.
//! When all are taken it waits as `QUEUED`, and says why. Work a person or an
//! automation started goes before benchmark trials and scorers' judges, and a
//! task that has begun goes before one that has not.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ofr_types::{RunId, RunState};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use crate::journal::CUT_OFF;
use crate::runtime::{Inner, Live, Stop, TaskCtx, put_state};

/// How long a task keeps a place it has just stopped using, so that its next
/// turn follows at once and tasks do not take turns.
const KEPT: Duration = Duration::from_secs(2);

/// Who goes first: the lowest.
type Rank = (bool, bool);

/// The places, and who waits for one.
pub(crate) struct Places {
    limit: Option<usize>,
    state: Mutex<State>,
}

struct State {
    free: usize,
    arrived: u64,
    waiting: BTreeMap<(Rank, u64), oneshot::Sender<Place>>,
}

/// A place, given to the next in line when dropped.
pub(crate) struct Place(Option<Arc<Places>>);

impl Places {
    pub fn new(limit: Option<usize>) -> Arc<Self> {
        Arc::new(Self {
            limit,
            state: Mutex::new(State {
                free: limit.unwrap_or(0),
                arrived: 0,
                waiting: BTreeMap::new(),
            }),
        })
    }

    /// A place, or what brings one once it is this one's turn.
    fn take(self: &Arc<Self>, rank: Rank) -> Result<Place, oneshot::Receiver<Place>> {
        if self.limit.is_none() {
            return Ok(Place(None));
        }
        let mut state = self.state.lock().unwrap();
        if state.free > 0 {
            state.free -= 1;
            return Ok(Place(Some(self.clone())));
        }
        let (tx, rx) = oneshot::channel();
        state.arrived += 1;
        let key = (rank, state.arrived);
        state.waiting.insert(key, tx);
        Err(rx)
    }

    /// Why a run waits.
    fn reason(&self) -> String {
        let runs = match self.limit.unwrap_or_default() {
            1 => "1 run is".to_string(),
            n => format!("{n} runs are"),
        };
        format!("{runs} working, which is the most at once; this one starts when there is room")
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let Some(places) = self.0.take() else { return };
        loop {
            let next = {
                let mut state = places.state.lock().unwrap();
                let next = state.waiting.pop_first();
                if next.is_none() {
                    state.free += 1;
                }
                next
            };
            let Some((_, tx)) = next else { return };
            match tx.send(Place(Some(places.clone()))) {
                Ok(()) => return,
                // It stopped waiting: the one after it, then.
                Err(mut unwanted) => unwanted.0 = None,
            }
        }
    }
}

/// The places a task holds.
#[derive(Default)]
pub(crate) struct Held {
    /// The runs at work.
    working: Mutex<HashMap<RunId, Work>>,
    /// One it stopped using a moment ago, by when.
    kept: Mutex<Option<(u64, Place)>>,
    /// It has had one before.
    begun: AtomicBool,
}

#[derive(Default)]
struct Work {
    /// `None` while it waits for runs it spawned.
    place: Option<Place>,
    /// How many it waits for.
    spawned: usize,
}

impl Held {
    /// Give up a place kept for the next turn: a person comes first.
    pub fn release(&self) {
        let kept = self.kept.lock().unwrap().take();
        drop(kept);
    }

    fn take_kept(&self) -> Option<Place> {
        self.kept.lock().unwrap().take().map(|(_, place)| place)
    }
}

/// Keep a place for the task's next turn, for a moment.
fn keep(ctx: &Arc<TaskCtx>, place: Place) {
    static KEEPS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let Ok(rt) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let id = KEEPS.fetch_add(1, Ordering::Relaxed);
    {
        let mut kept = ctx.places.kept.lock().unwrap();
        if kept.is_some() {
            drop(kept);
            return;
        }
        *kept = Some((id, place));
    }
    let ctx = Arc::downgrade(ctx);
    rt.spawn(async move {
        tokio::time::sleep(KEPT).await;
        if let Some(ctx) = ctx.upgrade() {
            let mut kept = ctx.places.kept.lock().unwrap();
            let old = match &*kept {
                Some((k, _)) if *k == id => kept.take(),
                _ => None,
            };
            drop(kept);
            drop(old);
        }
    });
}

fn rank(ctx: &TaskCtx) -> Rank {
    let test = ctx.trial.is_some() || ctx.judge.is_some();
    (test, !ctx.places.begun.load(Ordering::SeqCst))
}

/// A run at work, until dropped.
pub(crate) struct Working {
    ctx: Arc<TaskCtx>,
    run: RunId,
}

impl Working {
    fn new(ctx: &Arc<TaskCtx>, run: RunId, place: Place) -> Self {
        ctx.places.begun.store(true, Ordering::SeqCst);
        let work = Work {
            place: Some(place),
            spawned: 0,
        };
        ctx.places.working.lock().unwrap().insert(run, work);
        Self { ctx: ctx.clone(), run }
    }
}

impl Drop for Working {
    fn drop(&mut self) {
        let work = self.ctx.places.working.lock().unwrap().remove(&self.run);
        if let Some(place) = work.and_then(|w| w.place) {
            keep(&self.ctx, place);
        }
    }
}

/// Wait until the run may work. When it had to wait, what it may spend is
/// looked at again, unless `spend` is false.
pub(crate) async fn work(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    live: &mut Live,
    spend: bool,
) -> Result<Working, Stop> {
    let run = live.run.id;
    loop {
        let taken = match ctx.places.take_kept() {
            Some(place) => Ok(place),
            None => inner.places.take(rank(ctx)),
        };
        let waiting = match taken {
            Ok(place) => return Ok(Working::new(ctx, run, place)),
            // ofrd stops: what starts now is interrupted at once.
            Err(_) if inner.interrupt.is_cancelled() => return Ok(Working::new(ctx, run, Place(None))),
            Err(waiting) => waiting,
        };
        let before = (live.run.state, live.run.reason.take());
        live.run.state = RunState::Queued;
        live.run.reason = Some(inner.places.reason());
        put_state(inner, ctx, &live.run);
        let cut_off = ctx.cut_off(run);
        let place = tokio::select! {
            p = waiting => p.map_err(|_| Stop::error("ofrd lost the line of waiting runs"))?,
            _ = ctx.cancel.cancelled() => return Err(Stop::cancelled()),
            _ = cut_off.cancelled() => return Err(Stop::error(CUT_OFF)),
        };
        if inner.interrupt.is_cancelled() {
            // ofrd stops: the run waits on after the restart.
            std::future::pending::<()>().await;
        }
        (live.run.state, live.run.reason) = before;
        if live.run.state == RunState::Queued {
            live.run.state = RunState::Inprogress;
        }
        put_state(inner, ctx, &live.run);
        ctx.touch();
        // Others may have spent the rest of the month meanwhile.
        if !spend || inner.reached(ctx).ok().flatten().is_none() {
            return Ok(Working::new(ctx, run, place));
        }
        drop(place);
        crate::limits::may_spend(inner, ctx, live).await?;
    }
}

/// A run whose agent waits for one it spawned, which needs its place.
pub(crate) struct Lent<'a> {
    ctx: &'a Arc<TaskCtx>,
    run: RunId,
    waits: bool,
}

impl<'a> Lent<'a> {
    pub fn new(ctx: &'a Arc<TaskCtx>, run: RunId) -> Self {
        let place = ctx.places.working.lock().unwrap().get_mut(&run).and_then(|w| {
            w.spawned += 1;
            w.place.take()
        });
        if let Some(place) = place {
            keep(ctx, place);
        }
        Self { ctx, run, waits: true }
    }

    /// The spawned run ended. Unless its caller waits for others too, it goes
    /// on once it has a place again, or `cut` ends it.
    pub async fn back(mut self, inner: &Inner, cut: &CancellationToken) {
        if !self.ended() {
            return;
        }
        let taken = match self.ctx.places.take_kept() {
            Some(place) => Ok(place),
            None => inner.places.take(rank(self.ctx)),
        };
        let place = match taken {
            Ok(place) => place,
            Err(waiting) => tokio::select! {
                Ok(p) = waiting => p,
                _ = cut.cancelled() => return,
                _ = inner.interrupt.cancelled() => return,
                else => return,
            },
        };
        let mut place = Some(place);
        if let Some(w) = self.ctx.places.working.lock().unwrap().get_mut(&self.run)
            && w.spawned == 0
            && w.place.is_none()
        {
            w.place = place.take();
        }
        if let Some(place) = place {
            keep(self.ctx, place);
        }
    }

    /// Note that the spawned run ended. Whether it was the last its caller,
    /// still at work, waited for.
    fn ended(&mut self) -> bool {
        if !std::mem::take(&mut self.waits) {
            return false;
        }
        let mut working = self.ctx.places.working.lock().unwrap();
        working.get_mut(&self.run).is_some_and(|w| {
            w.spawned = w.spawned.saturating_sub(1);
            w.spawned == 0
        })
    }
}

impl Drop for Lent<'_> {
    fn drop(&mut self) {
        self.ended();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const OWN: Rank = (false, true);
    const BEGUN: Rank = (false, false);
    const TEST: Rank = (true, false);

    #[test]
    fn the_next_in_line_gets_a_place() {
        let places = Places::new(Some(1));
        let first = places.take(OWN).ok().unwrap();
        let mut test = places.take(TEST).err().unwrap();
        let mut own = places.take(OWN).err().unwrap();
        let gone = places.take(BEGUN).err().unwrap();
        let mut later = places.take(OWN).err().unwrap();
        let mut begun = places.take(BEGUN).err().unwrap();
        drop(gone);
        drop(first);
        for next in [&mut begun, &mut own, &mut later, &mut test] {
            // Dropped here, so it goes on to the next.
            assert!(next.try_recv().is_ok());
        }
        assert_eq!(places.state.lock().unwrap().free, 1);
        assert!(places.take(TEST).is_ok());
    }

    #[test]
    fn a_place_given_to_one_that_left_is_not_lost() {
        let places = Places::new(Some(1));
        let first = places.take(OWN).ok().unwrap();
        let left = places.take(OWN).err().unwrap();
        drop(first);
        drop(left);
        assert_eq!(places.state.lock().unwrap().free, 1);
    }

    #[test]
    fn no_limit_lets_any_number_work() {
        let places = Places::new(None);
        let all: Vec<_> = (0..50).map(|_| places.take(OWN)).collect();
        assert!(all.iter().all(|p| p.is_ok()));
    }
}

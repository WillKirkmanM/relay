use std::sync::{Condvar, Mutex};
use std::thread;
use std::time::Duration;
use std::sync::Arc;

/// A cooperative synchronisation primitive for sequential, state-dependent processing.
pub struct Relay<S, T> {
    inner: Mutex<RelayState<S, T>>,
    cvar: Condvar,
}

struct RelayState<S, T> {
    stage: S,
    payload: Option<T>,
}

impl<S, T> Relay<S, T>
where
    S: PartialEq + Copy,
{
    /// Creates a new Relay initialised at a starting stage with an initial payload.
    pub fn new(initial_stage: S, payload: T) -> Self {
        Self {
            inner: Mutex::new(RelayState {
                stage: initial_stage,
                payload: Some(payload),
            }),
            cvar: Condvar::new(),
        }
    }

    /// Cooperatively blocks the current worker until the Relay reaches the `expected_stage`.
    /// 
    /// Takes ownership of the payload `T` out of the Relay so the worker can process 
    /// it sequentially without holding a lock.
    pub fn wait_for(&self, expected_stage: S) -> T {
        let mut guard = self.inner.lock().unwrap();
        
        loop {
            // Check if it's our turn AND the payload is available
            if guard.stage == expected_stage {
                if let Some(payload) = guard.payload.take() {
                    return payload;
                }
            }
            // Yield to the OS and cooperatively wait for a stage change
            guard = self.cvar.wait(guard).unwrap();
        }
    }

    /// Advances the Relay to the next stage, passing the mutated payload `T` to the next worker.
    pub fn advance(&self, next_stage: S, payload: T) {
        let mut guard = self.inner.lock().unwrap();
        
        guard.stage = next_stage;
        guard.payload = Some(payload);
        
        // Notify all waiting workers. Only the worker waiting for `next_stage` will proceed.
        self.cvar.notify_all();
    }
}

// 1. Define the discrete stages of our sequential process
#[derive(Debug, Clone, Copy, PartialEq)]
enum PipelineStage {
    Initialize,
    Download,
    Process,
    Store,
    Complete,
}

// 2. Define the state that will be mutated sequentially
#[derive(Debug)]
struct JobState {
    id: u32,
    raw_data: String,
    processed_data: String,
}

fn main() {
    let initial_state = JobState {
        id: 101,
        raw_data: String::new(),
        processed_data: String::new(),
    };

    // Wrap the Relay in an Arc to share it across our worker pool
    let relay = Arc::new(Relay::new(PipelineStage::Initialize, initial_state));
    let mut handles = vec![];

    // Worker 1: The Downloader
    let r1 = Arc::clone(&relay);
    handles.push(thread::spawn(move || {
        let mut state = r1.wait_for(PipelineStage::Initialize);
        println!("Worker 1 (Download): Fetching data for Job {}", state.id);
        thread::sleep(Duration::from_millis(500)); 
        
        state.raw_data = "raw_binary_stream".to_string();
        r1.advance(PipelineStage::Download, state);
    }));

    // Worker 2: The Processor
    let r2 = Arc::clone(&relay);
    handles.push(thread::spawn(move || {
        let mut state = r2.wait_for(PipelineStage::Download);
        println!("Worker 2 (Process): Computing data...");
        thread::sleep(Duration::from_millis(500)); 
        
        state.processed_data = state.raw_data.to_uppercase();
        r2.advance(PipelineStage::Process, state);
    }));

    // Worker 3: The Storage Layer
    let r3 = Arc::clone(&relay);
    handles.push(thread::spawn(move || {
        let state = r3.wait_for(PipelineStage::Process);
        println!("Worker 3 (Store): Saving '{}' to database.", state.processed_data);
        thread::sleep(Duration::from_millis(500)); 
        
        r3.advance(PipelineStage::Complete, state);
    }));

    // Main thread waits for the final relay stage to complete
    let final_state = relay.wait_for(PipelineStage::Complete);
    println!("Main Thread: Job {} finished successfully.", final_state.id);

    for handle in handles {
        handle.join().unwrap();
    }
}
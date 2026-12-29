use runtime::JoinError;
use std::time::Duration;

#[test]
fn cancellation_drops_the_task_before_join_returns() {
    let runtime = runtime_async::runtime();
    let (tx, rx) = std::sync::mpsc::channel::<()>();
    let mut job = runtime.spawn(async move {
        let _tx = tx;
        std::future::pending::<()>().await;
    });
    assert!(!job.is_finished());
    job.abort();
    assert_eq!(runtime.block_on(&mut job), Err(JoinError::Cancelled));
    assert!(job.is_finished());
    assert_eq!(
        rx.try_recv(),
        Err(std::sync::mpsc::TryRecvError::Disconnected)
    );
}

#[test]
fn task_panic_is_reported_without_stopping_the_worker() {
    let runtime = runtime_async::runtime();
    let failed = runtime.spawn(async { panic!("intentional test panic") });
    assert_eq!(runtime.block_on(failed), Err(JoinError::Panicked));
    let timer = runtime.sleep(Duration::from_millis(1));
    let next = runtime.spawn(timer);
    assert_eq!(runtime.block_on(next), Ok(()));
}

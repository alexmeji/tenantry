//! Concurrent tenants never see each other's context, on a multi-threaded runtime where tasks
//! migrate between threads at every `.await`.

mod common;

use std::time::Duration;

use common::{id, store};
use tenantry::{Tenancy, current};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_crosstalk_between_interleaved_tenants() {
    const TENANTS: usize = 16;
    const TASKS_PER_TENANT: usize = 64;
    const YIELDS: usize = 20;

    let names: Vec<String> = (0..TENANTS).map(|i| format!("t{i}")).collect();
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    let tenancy = Tenancy::builder(store(&refs)).build();

    let mut set = tokio::task::JoinSet::new();
    for name in &names {
        for task in 0..TASKS_PER_TENANT {
            let tenancy = tenancy.clone();
            let expected = id(name);
            set.spawn(async move {
                tenancy
                    .run_by_id(&expected.clone(), async move {
                        for step in 0..YIELDS {
                            // Suspend so other tasks (other tenants) run on this thread, and so
                            // this task may resume on another thread.
                            if (task + step) % 3 == 0 {
                                tokio::time::sleep(Duration::from_micros(50)).await;
                            } else {
                                tokio::task::yield_now().await;
                            }
                            let seen = current().expect("tenant lost across .await");
                            assert_eq!(seen.id(), &expected, "crosstalk at step {step}");

                            // Spawned children must agree too.
                            let child =
                                tenantry::spawn(async { current().map(|c| c.id().clone()) });
                            assert_eq!(
                                child
                                    .await
                                    .expect("child panicked")
                                    .expect("child lost tenant"),
                                expected
                            );
                        }
                    })
                    .await
                    .expect("run failed");
            });
        }
    }

    let total = set.join_all().await.len();
    assert_eq!(total, TENANTS * TASKS_PER_TENANT);
    assert!(current().is_err());
}

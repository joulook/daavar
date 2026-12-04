    // ---- P3 row AT-10 (A2A cancel form), native reproduction on a2a-rs 7b6de5d. Appended to `mod tests` of
    // a2a-server/src/handler.rs by native-runs.sh. drive_execution applies an event (h:641) and then pushes it
    // (h:646-656); a cancel_task that runs completely in between (h:1306-1436) is acknowledged before that push is
    // POSTed. The window is held open by a push configuration store whose `list` for the execution's artifact waits
    // until the cancel has returned (or 1 s has passed): a slow configuration store or webhook lookup.

    struct At10Executor {
        release: Arc<Notify>,
    }

    impl crate::AgentExecutor for At10Executor {
        fn execute(&self, ctx: ExecutorContext) -> BoxStream<'static, Result<StreamResponse, A2AError>> {
            let release = self.release.clone();
            let working = status_event(&ctx, TaskState::Working, None);
            let artifact = artifact_event(&ctx, "late", None);
            Box::pin(stream::unfold(0u8, move |step| {
                let (release, working, artifact) = (release.clone(), working.clone(), artifact.clone());
                async move {
                    match step {
                        0 => Some((Ok(working), 1)),
                        1 => {
                            release.notified().await;
                            Some((Ok(artifact), 2))
                        }
                        _ => {
                            futures::future::pending::<()>().await;
                            None
                        }
                    }
                }
            }))
        }

        fn cancel(&self, ctx: ExecutorContext) -> BoxStream<'static, Result<StreamResponse, A2AError>> {
            Box::pin(stream::once(async move { Ok(status_event(&ctx, TaskState::Canceled, None)) }))
        }
    }

    /// Holds the first `list` after `arm` until `gate` is notified.
    struct At10GatedStore {
        inner: InMemoryPushConfigStore,
        armed: std::sync::atomic::AtomicBool,
        entered: Arc<Notify>,
        gate: Arc<Notify>,
    }

    #[async_trait]
    impl crate::PushConfigStore for At10GatedStore {
        async fn save(&self, config: TaskPushNotificationConfig) -> Result<TaskPushNotificationConfig, A2AError> {
            self.inner.save(config).await
        }
        async fn get(&self, task_id: &str, config_id: &str) -> Result<TaskPushNotificationConfig, A2AError> {
            self.inner.get(task_id, config_id).await
        }
        async fn list(&self, task_id: &str) -> Result<Vec<TaskPushNotificationConfig>, A2AError> {
            if self.armed.swap(false, Ordering::SeqCst) {
                let wait = self.gate.notified();
                self.entered.notify_one();
                wait.await;
            }
            self.inner.list(task_id).await
        }
        async fn delete(&self, task_id: &str, config_id: &str) -> Result<(), A2AError> {
            self.inner.delete(task_id, config_id).await
        }
        async fn delete_all(&self, task_id: &str) -> Result<(), A2AError> {
            self.inner.delete_all(task_id).await
        }
    }

    /// The webhook: records each POST with the instant it arrived (before it answers).
    async fn at10_capture(
        State(sender): State<mpsc::UnboundedSender<(std::time::Instant, StreamResponse)>>,
        body: Bytes,
    ) -> StatusCode {
        let at = std::time::Instant::now();
        sender.send((at, serde_json::from_slice(&body).unwrap())).unwrap();
        StatusCode::ACCEPTED
    }

    async fn at10_trial() -> (usize, usize, Vec<String>) {
        install_crypto_provider();
        let (sender, mut pushes) = mpsc::unbounded_channel();
        let app = Router::new().route("/", post(at10_capture)).with_state(sender);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let (shutdown, shutdown_rx) = oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = shutdown_rx.await;
                })
                .await
                .unwrap();
        });
        let release = Arc::new(Notify::new());
        let (entered, gate) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let store = Arc::new(At10GatedStore {
            inner: InMemoryPushConfigStore::new(),
            armed: std::sync::atomic::AtomicBool::new(false),
            entered: entered.clone(),
            gate: gate.clone(),
        });
        struct Shared(Arc<At10GatedStore>);
        #[async_trait]
        impl crate::PushConfigStore for Shared {
            async fn save(&self, c: TaskPushNotificationConfig) -> Result<TaskPushNotificationConfig, A2AError> {
                self.0.save(c).await
            }
            async fn get(&self, t: &str, c: &str) -> Result<TaskPushNotificationConfig, A2AError> {
                self.0.get(t, c).await
            }
            async fn list(&self, t: &str) -> Result<Vec<TaskPushNotificationConfig>, A2AError> {
                self.0.list(t).await
            }
            async fn delete(&self, t: &str, c: &str) -> Result<(), A2AError> {
                self.0.delete(t, c).await
            }
            async fn delete_all(&self, t: &str) -> Result<(), A2AError> {
                self.0.delete_all(t).await
            }
        }
        let handler = Arc::new(
            DefaultRequestHandler::new(At10Executor { release: release.clone() }, InMemoryTaskStore::new())
                .with_push_notifications(
                    Shared(store.clone()),
                    crate::HttpPushSender::new(Some(crate::HttpPushSenderConfig {
                        validate_urls: false,
                        ..Default::default()
                    })),
                ),
        );
        let mut request = SendMessageRequest { message: make_message(), configuration: None, metadata: None, tenant: None };
        request.configuration = Some(SendMessageConfiguration {
            accepted_output_modes: None,
            task_push_notification_config: Some(TaskPushNotificationConfig { url: url.clone(), ..push_config("") }),
            history_length: None,
            return_immediately: None,
        });
        let mut stream = handler.send_streaming_message(&ServiceParams::new(), request).await.unwrap();
        // the stream: the Task, then WORKING
        let mut task_id = String::new();
        loop {
            match timeout(Duration::from_secs(5), stream.next()).await.unwrap().unwrap().unwrap() {
                StreamResponse::Task(t) => task_id = t.id.clone(),
                StreamResponse::StatusUpdate(u) if u.status.state == TaskState::Working => {
                    task_id = u.task_id.clone();
                    break;
                }
                _ => {}
            }
        }
        let _working_push = timeout(Duration::from_secs(5), pushes.recv()).await.unwrap().unwrap();
        // the execution's next event: applied (h:641), then its push waits in `list`
        store.armed.store(true, Ordering::SeqCst);
        let in_list = entered.notified();
        release.notify_one();
        timeout(Duration::from_secs(5), in_list).await.unwrap();
        // the cancel, while that push is pending
        let h2 = handler.clone();
        let tid = task_id.clone();
        let mut cancel = tokio::spawn(async move {
            let r = h2
                .cancel_task(&ServiceParams::new(), CancelTaskRequest { id: tid, metadata: None, tenant: None })
                .await;
            (r, std::time::Instant::now())
        });
        let done = timeout(Duration::from_secs(1), &mut cancel).await;
        gate.notify_one();
        let (result, ack) = match done {
            Ok(j) => j.unwrap(),
            Err(_) => cancel.await.unwrap(),
        };
        assert_eq!(result.unwrap().status.state, TaskState::Canceled);
        // collect the pushes that follow, with their arrival instants
        let mut kinds = Vec::new();
        let (mut late_other, mut late_canceled) = (0, 0);
        while let Ok(Some((at, event))) = timeout(Duration::from_millis(500), pushes.recv()).await {
            let (kind, canceled) = match &event {
                StreamResponse::StatusUpdate(u) => (format!("Status({:?})", u.status.state), u.status.state == TaskState::Canceled),
                StreamResponse::ArtifactUpdate(_) => ("Artifact".to_string(), false),
                StreamResponse::Task(t) => (format!("Task({:?})", t.status.state), t.status.state == TaskState::Canceled),
                StreamResponse::Message(_) => ("Message".to_string(), false),
            };
            let late = at > ack;
            if late && canceled {
                late_canceled += 1;
            } else if late {
                late_other += 1;
            }
            kinds.push(format!("{kind}{}", if late { "@late" } else { "" }));
        }
        let _ = shutdown.send(());
        let _ = server.await;
        (late_other, late_canceled, kinds)
    }

    /// AT-10 (A2A cancel form): after cancel_task has returned the CANCELED task, no event of the task other than
    /// CANCELED is POSTed to the client's webhook. 20 trials.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn at10_no_push_after_the_cancel_returned() {
        let mut failed = 0;
        for i in 0..20 {
            let (late_other, late_canceled, kinds) = at10_trial().await;
            println!("AT10 trial {i}: late_non_canceled={late_other} late_canceled={late_canceled} pushes={kinds:?}");
            if late_other > 0 {
                failed += 1;
            }
        }
        println!("AT10 trials with a non-CANCELED push after the cancel returned: {failed} of 20");
        assert_eq!(failed, 0, "a push of the task was POSTed after its cancel was acknowledged");
    }

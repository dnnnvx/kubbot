mod alertmanager;
mod alerts;
mod answer;
mod cluster;
mod commands;
mod config;
mod firing;
mod handlers;
mod health;
mod kubsage;
mod markdown;
mod problems;
mod receiver;
mod session;

use anyhow::Context;
use kube::runtime::watcher;
use matrix_sdk::config::SyncSettings;
use matrix_sdk::{Client, LoopCtrl};
use tokio::signal::unix::{self, SignalKind};
use tracing::{info, warn};

use crate::alertmanager::Alertmanager;
use crate::alerts::Alerter;
use crate::cluster::Cluster;
use crate::config::{Config, Feature};
use crate::health::Health;
use crate::kubsage::Kubsage;

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,matrix_sdk=warn".into()),
        )
        .init();

    let config = Config::from_env()?;
    let cluster = Cluster::connect(&config).await?;
    let health = Health::default();
    health::serve(config.health_addr, health.clone()).await?;
    let client = session::login(&config).await?;

    // Handlers are registered after the first sync so the bot doesn't answer the backlog.
    let response = client.sync_once(SyncSettings::default()).await?;
    health.synced();
    // Optional, and the bot works without it: a failure doesn't stop it from starting.
    if let Some(passphrase) = &config.recovery_passphrase
        && let Err(err) = session::recover(&client, passphrase).await
    {
        warn!("recovery failed: {err:#}");
    }
    let kubsage = config
        .kubsage_url
        .as_deref()
        .map(Kubsage::new)
        .transpose()
        .context("building the kubsage client")?;
    client.add_event_handler_context(cluster.clone());
    client.add_event_handler_context(kubsage);
    let alertmanager = config
        .alertmanager_url
        .as_deref()
        .map(Alertmanager::new)
        .transpose()
        .context("building the Alertmanager client")?;
    client.add_event_handler_context(alertmanager.clone());
    if let Some(token) = config.alerts_token.clone() {
        let (watchdog, room) = (config.alert_watchdog_after, cluster.ops_room.clone());
        receiver::serve(config.alerts_addr, token, watchdog, client.clone(), room).await?;
    }
    client.add_event_handler(handlers::on_invite);
    client.add_event_handler(handlers::on_message);
    if cluster.enabled(Feature::Tekton) {
        tokio::spawn(alerts::watch_ci(
            client.clone(),
            cluster.clone(),
            config.tekton_forget_after,
        ));
    }
    match alertmanager {
        Some(alertmanager) => {
            let alerter = Alerter::new(alertmanager);
            tokio::spawn(alerter.clone().resend());
            start_checks(&cluster, &config, &alerter);
        }
        None => warn!("ALERTMANAGER_URL isn't set: the bot's own checks are off"),
    }
    let user = client.user_id().context("no user ID after login")?;
    info!(%user, "ready");

    let mut sigterm = unix::signal(SignalKind::terminate())?;
    tokio::select! {
        res = sync(&client, &health, response.next_batch) => res?,
        _ = sigterm.recv() => info!("SIGTERM, shutting down"),
        _ = tokio::signal::ctrl_c() => info!("SIGINT, shutting down"),
    }
    Ok(())
}

/// The bot's own checks, each a watch (or a poll) sending what it finds to Alertmanager.
fn start_checks(cluster: &Cluster, config: &Config, alerter: &Alerter) {
    if cluster.enabled(Feature::Kyverno) {
        for reports in [cluster.policy_reports(), cluster.cluster_policy_reports()] {
            let watch = alerter.clone().watch_problems(
                reports,
                watcher::Config::default(),
                problems::policy_failures,
            );
            tokio::spawn(watch);
        }
    }
    if cluster.enabled(Feature::Cilium) {
        let policies = [
            cluster.network_policies(),
            cluster.clusterwide_network_policies(),
        ];
        for api in policies {
            let watch = alerter.clone().watch_problems(
                api,
                watcher::Config::default(),
                problems::invalid_policies,
            );
            tokio::spawn(watch);
        }
    }
    if cluster.enabled(Feature::Pods) {
        let reasons = cluster.pod_stuck_reasons.clone();
        let unfinished = watcher::Config::default().fields(cluster::UNFINISHED_PODS);
        tokio::spawn(
            alerter
                .clone()
                .watch_problems(cluster.pods(), unfinished, move |pod| {
                    problems::stuck_containers(pod, &reasons)
                }),
        );
    }
    if cluster.enabled(Feature::Tofu) {
        tokio::spawn(alerter.clone().poll_tofu(cluster.clone(), config.tofu_poll));
    }
}

/// Syncs forever. A failed sync is logged and retried instead of ending the
/// loop; if failures last, the liveness probe gets the pod restarted.
async fn sync(client: &Client, health: &Health, token: String) -> matrix_sdk::Result<()> {
    let settings = SyncSettings::default().token(token);
    client
        .sync_with_result_callback(settings, |result| async move {
            match result {
                Ok(_) => health.synced(),
                Err(err) => warn!("sync failed: {err:#}"),
            }
            Ok(LoopCtrl::Continue)
        })
        .await
}

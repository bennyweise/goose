use std::convert::TryFrom;
use std::sync::Arc;

use crate::gaggle::pb;
use crate::goose::{GooseMethod, TransactionName};
use crate::metrics::{
    GooseMetric, GooseRawRequest, GooseRequestMetric, ScenarioMetric, TransactionMetric,
};

impl From<GooseMetric> for pb::WorkerMetric {
    fn from(metric: GooseMetric) -> Self {
        match metric {
            GooseMetric::Request(request) => pb::WorkerMetric {
                metric: Some(pb::worker_metric::Metric::Request((&*request).into())),
            },
            GooseMetric::Transaction(transaction) => pb::WorkerMetric {
                metric: Some(pb::worker_metric::Metric::Transaction(
                    (&transaction).into(),
                )),
            },
            GooseMetric::Scenario(scenario) => pb::WorkerMetric {
                metric: Some(pb::worker_metric::Metric::Scenario((&scenario).into())),
            },
            GooseMetric::All {
                request,
                transaction,
                scenario,
            } => pb::WorkerMetric {
                metric: Some(pb::worker_metric::Metric::All(pb::CombinedMetric {
                    request: Some((&*request).into()),
                    transaction: Some((&transaction).into()),
                    scenario: Some((&scenario).into()),
                })),
            },
        }
    }
}

impl TryFrom<pb::WorkerMetric> for GooseMetric {
    type Error = &'static str;

    fn try_from(metric: pb::WorkerMetric) -> Result<Self, Self::Error> {
        match metric.metric.ok_or("missing worker metric payload")? {
            pb::worker_metric::Metric::Request(request) => Ok(GooseMetric::Request(Box::new(
                GooseRequestMetric::try_from(request)?,
            ))),
            pb::worker_metric::Metric::Transaction(transaction) => Ok(GooseMetric::Transaction(
                TransactionMetric::try_from(transaction)?,
            )),
            pb::worker_metric::Metric::Scenario(scenario) => {
                Ok(GooseMetric::Scenario(ScenarioMetric::from(scenario)))
            }
            pb::worker_metric::Metric::All(all) => Ok(GooseMetric::All {
                request: Box::new(GooseRequestMetric::try_from(
                    all.request.ok_or("missing combined request metric")?,
                )?),
                transaction: TransactionMetric::try_from(
                    all.transaction
                        .ok_or("missing combined transaction metric")?,
                )?,
                scenario: ScenarioMetric::from(
                    all.scenario.ok_or("missing combined scenario metric")?,
                ),
            }),
        }
    }
}

impl From<&GooseRequestMetric> for pb::RequestMetric {
    fn from(request: &GooseRequestMetric) -> Self {
        pb::RequestMetric {
            elapsed: request.elapsed,
            scenario_index: request.scenario_index as u64,
            scenario_name: request.scenario_name.to_string(),
            transaction_index: request.transaction_index as u64,
            transaction_name: Some((&request.transaction_name).into()),
            raw: Some((&request.raw).into()),
            name: request.name.to_string(),
            final_url: request.final_url.clone(),
            redirected: request.redirected,
            response_time: request.response_time,
            status_code: request.status_code as u32,
            success: request.success,
            update: request.update,
            user: request.user as u64,
            error: request.error.clone(),
            coordinated_omission_elapsed: request.coordinated_omission_elapsed,
            user_cadence: request.user_cadence,
        }
    }
}

impl TryFrom<pb::RequestMetric> for GooseRequestMetric {
    type Error = &'static str;

    fn try_from(request: pb::RequestMetric) -> Result<Self, Self::Error> {
        Ok(GooseRequestMetric {
            elapsed: request.elapsed,
            scenario_index: request.scenario_index as usize,
            scenario_name: Arc::from(request.scenario_name),
            transaction_index: request.transaction_index as usize,
            transaction_name: request
                .transaction_name
                .ok_or("missing transaction name")?
                .try_into()?,
            raw: request.raw.ok_or("missing raw request")?.try_into()?,
            name: Arc::from(request.name),
            final_url: request.final_url,
            redirected: request.redirected,
            response_time: request.response_time,
            status_code: request.status_code as u16,
            success: request.success,
            update: request.update,
            user: request.user as usize,
            error: request.error,
            coordinated_omission_elapsed: request.coordinated_omission_elapsed,
            user_cadence: request.user_cadence,
        })
    }
}

impl From<&TransactionMetric> for pb::TransactionMetric {
    fn from(transaction: &TransactionMetric) -> Self {
        pb::TransactionMetric {
            elapsed: transaction.elapsed,
            scenario_index: transaction.scenario_index as u64,
            transaction_index: transaction.transaction_index as u64,
            name: transaction.name.to_string(),
            run_time: transaction.run_time,
            success: transaction.success,
            user: transaction.user as u64,
        }
    }
}

impl TryFrom<pb::TransactionMetric> for TransactionMetric {
    type Error = &'static str;

    fn try_from(transaction: pb::TransactionMetric) -> Result<Self, Self::Error> {
        Ok(TransactionMetric {
            elapsed: transaction.elapsed,
            scenario_index: transaction.scenario_index as usize,
            transaction_index: transaction.transaction_index as usize,
            name: Arc::from(transaction.name),
            run_time: transaction.run_time,
            success: transaction.success,
            user: transaction.user as usize,
        })
    }
}

impl From<&ScenarioMetric> for pb::ScenarioMetric {
    fn from(scenario: &ScenarioMetric) -> Self {
        pb::ScenarioMetric {
            elapsed: scenario.elapsed,
            name: scenario.name.to_string(),
            index: scenario.index as u64,
            run_time: scenario.run_time,
            user: scenario.user as u64,
        }
    }
}

impl From<pb::ScenarioMetric> for ScenarioMetric {
    fn from(scenario: pb::ScenarioMetric) -> Self {
        ScenarioMetric {
            elapsed: scenario.elapsed,
            name: Arc::from(scenario.name),
            index: scenario.index as usize,
            run_time: scenario.run_time,
            user: scenario.user as usize,
        }
    }
}

impl From<&GooseRawRequest> for pb::RawRequest {
    fn from(raw: &GooseRawRequest) -> Self {
        pb::RawRequest {
            method: pb::GooseMethod::from(raw.method) as i32,
            url: raw.url.clone(),
            headers: raw.headers.clone(),
            body: raw.body.clone(),
            custom_method: raw.custom_method.clone(),
        }
    }
}

impl TryFrom<pb::RawRequest> for GooseRawRequest {
    type Error = &'static str;

    fn try_from(raw: pb::RawRequest) -> Result<Self, Self::Error> {
        Ok(GooseRawRequest {
            method: GooseMethod::try_from(
                pb::GooseMethod::try_from(raw.method).map_err(|_| "invalid goose method")?,
            )?,
            url: raw.url,
            headers: raw.headers,
            body: raw.body,
            custom_method: raw.custom_method,
        })
    }
}

impl From<GooseMethod> for pb::GooseMethod {
    fn from(method: GooseMethod) -> Self {
        match method {
            GooseMethod::Delete => pb::GooseMethod::Delete,
            GooseMethod::Get => pb::GooseMethod::Get,
            GooseMethod::Head => pb::GooseMethod::Head,
            GooseMethod::Patch => pb::GooseMethod::Patch,
            GooseMethod::Post => pb::GooseMethod::Post,
            GooseMethod::Put => pb::GooseMethod::Put,
            GooseMethod::Custom => pb::GooseMethod::Custom,
        }
    }
}

impl TryFrom<pb::GooseMethod> for GooseMethod {
    type Error = &'static str;

    fn try_from(method: pb::GooseMethod) -> Result<Self, Self::Error> {
        Ok(match method {
            pb::GooseMethod::Delete => GooseMethod::Delete,
            pb::GooseMethod::Get => GooseMethod::Get,
            pb::GooseMethod::Head => GooseMethod::Head,
            pb::GooseMethod::Patch => GooseMethod::Patch,
            pb::GooseMethod::Post => GooseMethod::Post,
            pb::GooseMethod::Put => GooseMethod::Put,
            pb::GooseMethod::Custom => GooseMethod::Custom,
        })
    }
}

impl From<&TransactionName> for pb::TransactionName {
    fn from(name: &TransactionName) -> Self {
        match name {
            TransactionName::InheritNameByRequests(name) => pb::TransactionName {
                name: Some(pb::transaction_name::Name::InheritNameByRequests(
                    name.to_string(),
                )),
            },
            TransactionName::TransactionOnly(name) => pb::TransactionName {
                name: Some(pb::transaction_name::Name::TransactionOnly(
                    name.to_string(),
                )),
            },
        }
    }
}

impl TryFrom<pb::TransactionName> for TransactionName {
    type Error = &'static str;

    fn try_from(name: pb::TransactionName) -> Result<Self, Self::Error> {
        match name.name.ok_or("missing transaction name payload")? {
            pb::transaction_name::Name::InheritNameByRequests(name) => {
                Ok(TransactionName::InheritNameByRequests(Arc::from(name)))
            }
            pb::transaction_name::Name::TransactionOnly(name) => {
                Ok(TransactionName::TransactionOnly(Arc::from(name)))
            }
        }
    }
}

use {
	crate::{Cli, Config, config::Telemetry as TelemetryConfig},
	opentelemetry as otel, opentelemetry_otlp as otel_otlp, opentelemetry_sdk as otel_sdk,
	otel_otlp::{WithExportConfig as _, WithTonicConfig as _},
	std::time::Duration,
};

pub struct Telemetry {
	pub tracer: otel_sdk::trace::Tracer,
	pub tracer_provider: otel_sdk::trace::SdkTracerProvider,
	pub meter_provider: otel_sdk::metrics::SdkMeterProvider,
	pub logger_provider: otel_sdk::logs::SdkLoggerProvider,
}

impl Cli {
	/// Initialize telemetry.
	pub fn initialize_telemetry(config: Option<&Config>) -> Option<Telemetry> {
		config
			.and_then(|config| config.telemetry.as_ref())
			.map(Telemetry::new)
	}
}

impl Telemetry {
	#[must_use]
	pub fn new(config: &TelemetryConfig) -> Self {
		let endpoint = config
			.endpoint
			.as_deref()
			.expect("missing telemetry endpoint");
		let service_name = config.service_name.as_deref().unwrap_or("tangram");
		let resource = otel_sdk::Resource::builder()
			.with_service_name(service_name.to_owned())
			.build();

		let trace_exporter = otel_otlp::SpanExporter::builder()
			.with_tonic()
			.with_endpoint(endpoint)
			.with_compression(otel_otlp::Compression::Zstd)
			.build()
			.expect("failed to create OTLP trace exporter");

		let tracer_provider = otel_sdk::trace::SdkTracerProvider::builder()
			.with_resource(resource.clone())
			.with_batch_exporter(trace_exporter)
			.build();

		let metric_exporter = otel_otlp::MetricExporter::builder()
			.with_tonic()
			.with_endpoint(endpoint)
			.with_compression(otel_otlp::Compression::Zstd)
			.build()
			.expect("failed to create OTLP metric exporter");

		let meter_provider = otel_sdk::metrics::SdkMeterProvider::builder()
			.with_resource(resource.clone())
			.with_reader(otel_sdk::metrics::PeriodicReader::builder(metric_exporter).build())
			.build();

		let log_exporter = otel_otlp::LogExporter::builder()
			.with_tonic()
			.with_endpoint(endpoint)
			.with_compression(otel_otlp::Compression::Zstd)
			.build()
			.expect("failed to create OTLP log exporter");

		let logger_provider = otel_sdk::logs::SdkLoggerProvider::builder()
			.with_resource(resource)
			.with_batch_exporter(log_exporter)
			.build();

		otel::global::set_meter_provider(meter_provider.clone());

		let tracer = otel::trace::TracerProvider::tracer(&tracer_provider, service_name.to_owned());

		Self {
			tracer,
			tracer_provider,
			meter_provider,
			logger_provider,
		}
	}

	pub async fn shutdown(self) {
		// Keep polling exporter I/O on the CLI runtime. A dedicated thread lets us
		// stop waiting even if the metrics SDK ignores its shutdown timeout.
		let (sender, receiver) = tokio::sync::oneshot::channel();
		let result = std::thread::Builder::new().spawn(move || {
			self.shutdown_blocking();
			let _ = sender.send(());
		});
		if let Err(error) = result {
			tracing::trace!(?error, "failed to start telemetry shutdown");
			return;
		}
		match tokio::time::timeout(Duration::from_millis(500), receiver).await {
			Ok(Ok(())) => (),
			Ok(Err(error)) => {
				tracing::trace!(?error, "telemetry shutdown thread exited unexpectedly");
			},
			Err(_) => tracing::trace!("timed out shutting down telemetry"),
		}
	}

	fn shutdown_blocking(self) {
		if let Err(error) = self.tracer_provider.shutdown() {
			tracing::trace!(?error, "failed to shut down tracer provider");
		}
		if let Err(error) = self.meter_provider.shutdown() {
			tracing::trace!(?error, "failed to shut down meter provider");
		}
		if let Err(error) = self.logger_provider.shutdown() {
			tracing::trace!(?error, "failed to shut down logger provider");
		}
	}
}

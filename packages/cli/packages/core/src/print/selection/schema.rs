/// Declare the selectable fields of a record alongside its command arguments.
#[macro_export]
macro_rules! fields {
	(get $output:ty; $($schema:tt)*) => {
		$crate::fields!($($schema)*);

		/// Print the complete get response or its selected data.
		pub async fn print_output(
			cli: &$crate::Cli,
			output: &$output,
			print: $crate::print::Options,
		) -> tangram_client::Result<()> {
			if print.raw {
				return $crate::Cli::print_raw(output).await;
			}
			cli.print_record(&output.data, print).await?;
			Ok(())
		}
	};

	($($schema:tt)*) => {
		$crate::selection_args!(Fields, FieldName, "fields", "Show the comma-separated fields in the given order."; $($schema)*);
	};
}

/// Declare the selectable columns of a table alongside its command arguments.
#[macro_export]
macro_rules! columns {
	($($schema:tt)*) => {
		$crate::selection_args!(Columns, ColumnName, "columns", "Show the comma-separated columns in the given order.", all; $($schema)*);
	};
}

// Use the same names for argument parsing, help, and rendering.
#[doc(hidden)]
#[macro_export]
macro_rules! selection_args {
	($type:ident, $name:ident, $flag:tt, $help:tt $(, $all:ident)?; $($key:ident),+ $(,)? $(; $($option:ident: $value:expr),+ $(,)?)?) => {
		#[derive(Clone, Debug, Default, usage_rs::Args)]
		pub struct $type {
			$(
				/// Show all columns.
				#[usage(long = "all-columns", conflicts = "--columns")]
				$all: bool,
			)?

			#[usage(long = $flag, delimiter = ',', value_enum, value_name = "NAMES", help = $help)]
			names: Option<Vec<$name>>,
		}

		#[derive(Clone, Debug)]
		struct $name(&'static str);

		impl $type {
			#[must_use]
			pub fn is_explicit(&self) -> bool {
				self.names.is_some() $(|| self.$all)?
			}

			pub fn apply(&self, options: &mut $crate::print::Options) -> tangram_client::Result<()> {
				use usage_rs::argv::spec::ValueEnum as _;
				let names = self.names.as_ref().map(|names| names.iter().map(|name| name.0).collect());
				let source = $crate::print::selection::Source {
					$($($option: $value,)+)?
					..Default::default()
				};
				options.select($name::CHOICES, source, false $(|| self.$all)?, names)
			}
		}

		impl usage_rs::argv::spec::ValueEnum for $name {
			const CHOICES: &'static [&'static str] = &[$(stringify!($key)),+];

			fn from_choice(value: &str) -> Option<Self> {
				Self::CHOICES.iter().copied().find(|name| *name == value).map(Self)
			}
		}
	};
}

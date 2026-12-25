use crate::{Enum, Field, Item, Struct, StructVariantField, Variant, VariantKind};

impl<'a> Item<'a> {
	pub fn parse(input: &'a syn::DeriveInput) -> syn::Result<Item<'a>> {
		let data = &input.data;
		let item = match data {
			syn::Data::Struct(data) => Item::Struct(Struct::parse(input, data)?),
			syn::Data::Enum(data) => Item::Enum(Enum::parse(input, data)?),
			syn::Data::Union(_) => {
				let message = "This macro cannot be used on unions.";
				return Err(syn::Error::new_spanned(input, message));
			},
		};
		Ok(item)
	}
}

impl<'a> Struct<'a> {
	pub fn parse(
		input: &'a syn::DeriveInput,
		data: &'a syn::DataStruct,
	) -> syn::Result<Struct<'a>> {
		// Initialize the attrs.
		let mut deny_unknown_fields = false;
		let mut display = false;
		let mut from_str = false;
		let mut into = None;
		let mut transparent = false;
		let mut try_from = None;

		// Get the tangram_serialize attr.
		let attr = input
			.attrs
			.iter()
			.find(|attr| attr.path().is_ident("tangram_serialize"));

		if let Some(attr) = attr {
			attr.parse_nested_meta(|meta| {
				if meta.path.is_ident("deny_unknown_fields") {
					deny_unknown_fields = true;
					Ok(())
				} else if meta.path.is_ident("display") {
					display = true;
					Ok(())
				} else if meta.path.is_ident("from_str") {
					from_str = true;
					Ok(())
				} else if meta.path.is_ident("into") {
					let value = meta.value()?;
					let lit: syn::LitStr = value.parse()?;
					into = Some(lit.parse()?);
					Ok(())
				} else if meta.path.is_ident("transparent") {
					transparent = true;
					Ok(())
				} else if meta.path.is_ident("try_from") {
					let value = meta.value()?;
					let lit: syn::LitStr = value.parse()?;
					try_from = Some(lit.parse()?);
					Ok(())
				} else {
					Err(meta.error("unsupported attribute"))
				}
			})?;
		}

		// Validate attributes.
		if deny_unknown_fields && (transparent || from_str || try_from.is_some()) {
			return Err(syn::Error::new_spanned(
				input,
				"deny_unknown_fields requires a struct that deserializes its own fields",
			));
		}
		if transparent && into.is_some() {
			return Err(syn::Error::new_spanned(
				input,
				"transparent attribute cannot be used together with into attribute",
			));
		}
		if transparent && try_from.is_some() {
			return Err(syn::Error::new_spanned(
				input,
				"transparent attribute cannot be used together with try_from attribute",
			));
		}
		if display && into.is_some() {
			return Err(syn::Error::new_spanned(
				input,
				"display attribute cannot be used together with into attribute",
			));
		}
		if display && try_from.is_some() {
			return Err(syn::Error::new_spanned(
				input,
				"display attribute cannot be used together with try_from attribute",
			));
		}
		if from_str && try_from.is_some() {
			return Err(syn::Error::new_spanned(
				input,
				"from_str attribute cannot be used together with try_from attribute",
			));
		}

		// Parse the fields.
		let mut fields = data
			.fields
			.iter()
			.map(Field::parse)
			.collect::<syn::Result<Vec<_>>>()?;

		// Sort the fields by ID, and reject two fields with the same ID.
		fields.sort_by_key(|field| field.id);
		let duplicate = fields
			.iter()
			.filter(|field| !field.skip && field.id.is_some())
			.collect::<Vec<_>>()
			.windows(2)
			.find(|pair| pair[0].id == pair[1].id)
			.map(|pair| pair[1].id.unwrap());
		if let Some(id) = duplicate {
			let message = format!("two fields have the id {id}");
			return Err(syn::Error::new_spanned(input, message));
		}

		// Create the struct.
		let struct_ = Struct {
			deny_unknown_fields,
			display,
			fields,
			from_str,
			ident: &input.ident,
			generics: &input.generics,
			into,
			transparent,
			try_from,
		};

		Ok(struct_)
	}
}

impl<'a> Field<'a> {
	pub fn parse(field: &'a syn::Field) -> syn::Result<Field<'a>> {
		// Initialize the attrs.
		let mut default = None;
		let mut deserialize_with = None;
		let mut display = false;
		let mut from_str = false;
		let mut id = None;
		let mut serialize_with = None;
		let mut skip = false;
		let mut skip_serializing_if = None;
		let mut with = None;

		// Get the ident.
		let ident = field.ident.as_ref();

		// Get the tangram_serialize attr.
		let attr = field
			.attrs
			.iter()
			.find(|attr| attr.path().is_ident("tangram_serialize"));

		// Parse the list items.
		if let Some(attr) = attr {
			attr.parse_nested_meta(|meta| {
				if meta.path.is_ident("deserialize_with") {
					let value = meta.value()?;
					let lit: syn::LitStr = value.parse()?;
					deserialize_with = Some(lit.value());
					Ok(())
				} else if meta.path.is_ident("id") {
					let value = meta.value()?;
					let lit: syn::LitInt = value.parse()?;
					id = Some(lit.base10_parse()?);
					Ok(())
				} else if meta.path.is_ident("serialize_with") {
					let value = meta.value()?;
					let lit: syn::LitStr = value.parse()?;
					serialize_with = Some(lit.value());
					Ok(())
				} else if meta.path.is_ident("skip_serializing_if") {
					let value = meta.value()?;
					let lit: syn::LitStr = value.parse()?;
					skip_serializing_if = Some(lit.value());
					Ok(())
				} else if meta.path.is_ident("with") {
					let value = meta.value()?;
					let lit: syn::LitStr = value.parse()?;
					with = Some(lit.value());
					Ok(())
				} else if meta.path.is_ident("display") {
					display = true;
					Ok(())
				} else if meta.path.is_ident("from_str") {
					from_str = true;
					Ok(())
				} else if meta.path.is_ident("skip") {
					skip = true;
					Ok(())
				} else if meta.path.is_ident("default") {
					if meta.input.peek(syn::Token![=]) {
						let value = meta.value()?;
						let lit: syn::LitStr = value.parse()?;
						default = Some(lit.value());
					} else {
						default = Some(String::new());
					}
					Ok(())
				} else {
					Err(meta.error("unsupported attribute"))
				}
			})?;
		}

		// Validate attribute combinations.
		if with.is_some() && (deserialize_with.is_some() || serialize_with.is_some()) {
			return Err(syn::Error::new_spanned(
				field,
				"with attribute cannot be used together with serialize_with or deserialize_with attributes",
			));
		}

		if let Some(with) = with {
			deserialize_with = Some(format!("{with}::deserialize"));
			serialize_with = Some(format!("{with}::serialize"));
		}

		if display && serialize_with.is_some() {
			return Err(syn::Error::new_spanned(
				field,
				"display attribute cannot be used together with serialize_with attribute",
			));
		}

		if display && deserialize_with.is_some() {
			return Err(syn::Error::new_spanned(
				field,
				"display attribute cannot be used together with deserialize_with attribute",
			));
		}

		if from_str && deserialize_with.is_some() {
			return Err(syn::Error::new_spanned(
				field,
				"from_str attribute cannot be used together with deserialize_with attribute",
			));
		}

		if default.is_some() && skip {
			return Err(syn::Error::new_spanned(
				field,
				"default attribute cannot be used together with skip attribute",
			));
		}

		if skip_serializing_if.is_some() && skip {
			return Err(syn::Error::new_spanned(
				field,
				"skip_serializing_if attribute cannot be used together with skip attribute",
			));
		}

		Ok(Field {
			default,
			deserialize_with,
			display,
			from_str,
			id,
			ident,
			serialize_with,
			skip,
			skip_serializing_if,
		})
	}
}

impl<'a> Enum<'a> {
	pub fn parse(input: &'a syn::DeriveInput, data: &'a syn::DataEnum) -> syn::Result<Enum<'a>> {
		// Initialize the attrs.
		let mut display = false;
		let mut from_str = false;
		let mut into = None;
		let mut try_from = None;
		let mut untagged = false;

		// Get the tangram_serialize attr.
		let attr = input
			.attrs
			.iter()
			.find(|attr| attr.path().is_ident("tangram_serialize"));

		if let Some(attr) = attr {
			attr.parse_nested_meta(|meta| {
				if meta.path.is_ident("into") {
					let value = meta.value()?;
					let lit: syn::LitStr = value.parse()?;
					into = Some(lit.parse()?);
					Ok(())
				} else if meta.path.is_ident("display") {
					display = true;
					Ok(())
				} else if meta.path.is_ident("from_str") {
					from_str = true;
					Ok(())
				} else if meta.path.is_ident("try_from") {
					let value = meta.value()?;
					let lit: syn::LitStr = value.parse()?;
					try_from = Some(lit.parse()?);
					Ok(())
				} else if meta.path.is_ident("untagged") {
					untagged = true;
					Ok(())
				} else {
					Err(meta.error("unsupported attribute"))
				}
			})?;
		}

		// Validate attribute combinations.
		if display && into.is_some() {
			return Err(syn::Error::new_spanned(
				input,
				"display attribute cannot be used together with into attribute",
			));
		}

		if display && try_from.is_some() {
			return Err(syn::Error::new_spanned(
				input,
				"display attribute cannot be used together with try_from attribute",
			));
		}

		if from_str && try_from.is_some() {
			return Err(syn::Error::new_spanned(
				input,
				"from_str attribute cannot be used together with try_from attribute",
			));
		}

		if untagged && display {
			return Err(syn::Error::new_spanned(
				input,
				"untagged attribute cannot be used together with display attribute",
			));
		}

		if untagged && from_str {
			return Err(syn::Error::new_spanned(
				input,
				"untagged attribute cannot be used together with from_str attribute",
			));
		}

		if untagged && into.is_some() {
			return Err(syn::Error::new_spanned(
				input,
				"untagged attribute cannot be used together with into attribute",
			));
		}

		if untagged && try_from.is_some() {
			return Err(syn::Error::new_spanned(
				input,
				"untagged attribute cannot be used together with try_from attribute",
			));
		}

		// Parse the variants.
		let mut variants = data
			.variants
			.iter()
			.map(Variant::parse)
			.collect::<syn::Result<Vec<_>>>()?;

		// Sort the variants by ID if not untagged, and reject two variants with the same ID.
		if !untagged {
			variants.sort_by_key(|field| field.id);
			let duplicate = variants
				.windows(2)
				.find(|pair| pair[0].id.is_some() && pair[0].id == pair[1].id)
				.map(|pair| pair[1].id.unwrap());
			if let Some(id) = duplicate {
				let message = format!("two variants have the id {id}");
				return Err(syn::Error::new_spanned(input, message));
			}
		}

		// Create the enum.
		let enum_ = Enum {
			display,
			from_str,
			ident: &input.ident,
			generics: &input.generics,
			into,
			try_from,
			untagged,
			variants,
		};

		Ok(enum_)
	}
}

impl<'a> Variant<'a> {
	pub fn parse(variant: &'a syn::Variant) -> syn::Result<Variant<'a>> {
		// Initialize the attrs.
		let mut id = None;

		// Get the ident.
		let ident = &variant.ident;

		// Determine the variant kind based on the fields.
		let variant_kind = match &variant.fields {
			syn::Fields::Unit => VariantKind::Unit,
			syn::Fields::Unnamed(fields) => {
				let types = fields.unnamed.iter().map(|f| &f.ty).collect();
				VariantKind::Tuple(types)
			},
			syn::Fields::Named(fields) => {
				let struct_fields = fields
					.named
					.iter()
					.map(|f| {
						let field_ident = f.ident.as_ref().ok_or_else(|| {
							syn::Error::new_spanned(f, "Struct field must have a name")
						})?;
						Ok(StructVariantField {
							ident: field_ident,
							ty: &f.ty,
						})
					})
					.collect::<syn::Result<Vec<_>>>()?;
				VariantKind::Struct(struct_fields)
			},
		};

		// Get the tangram_serialize attr.
		let attr = variant
			.attrs
			.iter()
			.find(|attr| attr.path().is_ident("tangram_serialize"));

		if let Some(attr) = attr {
			attr.parse_nested_meta(|meta| {
				if meta.path.is_ident("id") {
					let value = meta.value()?;
					let lit: syn::LitInt = value.parse()?;
					id = Some(lit.base10_parse()?);
					Ok(())
				} else {
					Err(meta.error("unsupported attribute"))
				}
			})?;
		}

		Ok(Variant {
			id,
			ident,
			kind: variant_kind,
		})
	}
}

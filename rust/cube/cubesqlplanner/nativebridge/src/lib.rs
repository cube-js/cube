use itertools::Itertools;
use proc_macro::TokenStream;
use proc_macro2::Ident;
use quote::{format_ident, quote, ToTokens};
use syn::parse::{Parse, ParseStream};
use syn::spanned::Spanned;
use syn::token::PathSep;
use syn::LitStr;
use syn::{
    parse_macro_input, punctuated::Punctuated, Data, DeriveInput, Fields, FnArg, Item, Meta, Pat,
    Path, PathArguments, PathSegment, ReturnType, TraitItem, TraitItemFn, Type,
};
#[proc_macro_attribute]
pub fn native_bridge(args: TokenStream, input: TokenStream) -> proc_macro::TokenStream {
    let mut svc = parse_macro_input!(input as NativeService);
    let args = parse_macro_input!(args with Punctuated::<Meta, syn::Token![,]>::parse_terminated);
    for arg in args.iter() {
        match arg {
            Meta::Path(p) => {
                if p.is_ident("without_imports") {
                    svc.without_imports = true;
                } else if p.is_ident("with_static_meta") {
                    svc.with_static_meta = true;
                } else if looks_like_flag(p) {
                    return syn::Error::new(
                        p.span(),
                        "unknown native_bridge flag (expected `without_imports` or `with_static_meta`)",
                    )
                    .to_compile_error()
                    .into();
                } else {
                    svc.static_data_type = Some(p.clone())
                }
            }
            _ => {}
        }
    }

    proc_macro::TokenStream::from(svc.into_token_stream())
}

fn looks_like_flag(path: &Path) -> bool {
    if path.segments.len() != 1 {
        return false;
    }
    let ident = &path.segments.first().unwrap().ident;
    ident
        .to_string()
        .chars()
        .next()
        .map(|c| c.is_ascii_lowercase())
        .unwrap_or(false)
}

struct NativeService {
    ident: Ident,
    methods: Vec<NativeMethod>,
    pub static_data_type: Option<Path>,
    pub without_imports: bool,
    pub with_static_meta: bool,
}

enum NativeMethodType {
    Call,
    Getter,
}

struct NativeMethodParams {
    pub method_type: NativeMethodType,
    pub is_optional: bool,
    pub is_vec: bool,
    pub custom_name: Option<String>,
}

impl Default for NativeMethodParams {
    fn default() -> Self {
        Self {
            method_type: NativeMethodType::Call,
            is_optional: false,
            is_vec: false,
            custom_name: None,
        }
    }
}

struct NativeOutputParams {
    type_path: Path,
    original_type: Path,
    dynamic_container_path: Option<Path>,
}

impl NativeOutputParams {
    fn type_path_if_dynamic(&self) -> Option<Path> {
        if self.dynamic_container_path.is_some() {
            Some(self.type_path.clone())
        } else {
            None
        }
    }
}

struct NativeArgumentTyped {
    ident: Ident,
    downcast_type_path: Option<Path>,
}

struct NativeMethod {
    ident: Ident,
    //custom_js_name: Option<String>
    args: Vec<FnArg>,
    typed_args: Vec<NativeArgumentTyped>,
    output: ReturnType,
    output_params: NativeOutputParams,
    method_params: NativeMethodParams,
}

impl Parse for NativeService {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let trait_item = input.call(Item::parse)?;
        let svc = match trait_item {
            Item::Trait(trait_item) => {
                let methods = trait_item
                    .items
                    .iter()
                    .filter_map(|item| match item {
                        TraitItem::Fn(method_item) => {
                            let method_params = Self::parse_method_params(method_item).unwrap();
                            let args = method_item.sig.inputs.iter().cloned().collect::<Vec<_>>();
                            let typed_args = Self::parse_method_typed_args(&args).unwrap();
                            Some(NativeMethod {
                                ident: method_item.sig.ident.clone(),
                                args,
                                typed_args,
                                output: method_item.sig.output.clone(),
                                output_params: Self::get_output_for_deserializer(
                                    &method_item.sig.output,
                                    method_params.is_optional,
                                    method_params.is_vec,
                                )
                                .unwrap(),
                                method_params,
                            })
                        }
                        _ => None,
                    })
                    .collect::<Vec<_>>();
                NativeService {
                    ident: trait_item.ident.clone(),
                    methods,
                    static_data_type: None,
                    without_imports: false,
                    with_static_meta: false,
                }
            }
            x => {
                return Err(syn::Error::new(
                    x.span(),
                    "Only trait can be annotated as a service",
                ))
            }
        };
        Ok(svc)
    }
}

impl NativeService {
    fn parse_method_typed_args(args: &Vec<FnArg>) -> syn::Result<Vec<NativeArgumentTyped>> {
        args.iter()
            .filter_map(|a| match a {
                FnArg::Typed(ty) => match ty.pat.as_ref() {
                    Pat::Ident(id) => {
                        let dyn_type = Self::get_type_from_possible_dyn_type(&ty.ty);
                        match dyn_type {
                            Ok(dyn_type) => Some(Ok(NativeArgumentTyped {
                                ident: id.ident.clone(),
                                downcast_type_path: dyn_type.type_path_if_dynamic(),
                            })),
                            Err(e) => Some(Err(e)),
                        }
                    }
                    _ => panic!("Unexpected pattern in native_bridge trait method argument"),
                },
                FnArg::Receiver(_) => None,
            })
            .collect::<Result<Vec<_>, _>>()
    }

    fn parse_method_params(method_item: &TraitItemFn) -> syn::Result<NativeMethodParams> {
        let mut method_params = NativeMethodParams::default();

        if method_item.attrs.len() > 0 {
            for attr in method_item.attrs.iter() {
                if attr.path().is_ident("nbridge") {
                    attr.parse_nested_meta(|meta| {
                        if meta.path.is_ident("optional") {
                            method_params.is_optional = true;
                            return Ok(());
                        }
                        if meta.path.is_ident("field") {
                            method_params.method_type = NativeMethodType::Getter;
                            return Ok(());
                        }
                        if meta.path.is_ident("vec") {
                            method_params.is_vec = true;
                            return Ok(());
                        }
                        if meta.path.is_ident("rename") {
                            method_params.custom_name =
                                Some(meta.value()?.parse::<LitStr>()?.value());
                        }

                        Ok(())
                    })?;
                }
            }
        }
        Ok(method_params)
    }
    fn get_output_for_deserializer(
        tp: &ReturnType,
        optional: bool,
        vec: bool,
    ) -> syn::Result<NativeOutputParams> {
        let mut expected_type = "Result<_>".to_string();
        if optional {
            expected_type = expected_type.replace("_", "Option<_>");
        }
        if vec {
            expected_type = expected_type.replace("_", "Vec<_>");
        }
        let s = match tp {
            ReturnType::Default => Err(syn::Error::new(
                tp.span(),
                format!("Return type should be {}", expected_type),
            )),
            ReturnType::Type(_, tt) => match tt.as_ref() {
                syn::Type::Path(tp) => {
                    let segs = &tp.path.segments;
                    Self::get_deserializer_output_for_result(segs, optional, vec, &expected_type)
                }
                _ => Err(syn::Error::new(
                    tp.span(),
                    format!("Return type should be {}", expected_type),
                )),
            },
        };
        s
    }

    fn get_deserializer_output_for_result(
        segs: &Punctuated<PathSegment, PathSep>,
        optional: bool,
        vec: bool,
        expected_type: &str,
    ) -> syn::Result<NativeOutputParams> {
        let seg = segs.last().ok_or(syn::Error::new(
            segs.span(),
            "Return type should be Result<_>",
        ))?;
        if seg.ident.to_string() == "Result" {
            let mut args = seg.arguments.clone();
            if optional {
                args = Self::extract_output_for_nested_type(&args, "Option", expected_type)?;
            }
            if vec {
                args = Self::extract_output_for_nested_type(&args, "Vec", expected_type)?;
            }
            Self::get_type_for_deserialize_from_result_args(&args, expected_type)
        } else {
            Err(syn::Error::new(
                seg.span(),
                "Return type should be Result<_>",
            ))
        }
    }

    fn extract_output_for_nested_type(
        args: &PathArguments,
        type_to_extract: &str,
        expected_type: &str,
    ) -> syn::Result<PathArguments> {
        let error_message = format!("Return type should be {expected_type}");
        match args {
            syn::PathArguments::AngleBracketed(args) => {
                let arg = args
                    .args
                    .first()
                    .ok_or(syn::Error::new(args.span(), error_message.clone()))?;
                match arg {
                    syn::GenericArgument::Type(tp) => match tp {
                        Type::Path(tp) => {
                            let segs = &tp.path.segments;
                            let seg = segs.last().ok_or(syn::Error::new(
                                tp.span(),
                                "Return type should be Result<Option<_>>",
                            ))?;
                            if seg.ident.to_string() == type_to_extract {
                                let args = &seg.arguments;
                                Ok(args.clone())
                            } else {
                                Err(syn::Error::new(seg.span(), error_message.clone()))
                            }
                        }
                        _ => Err(syn::Error::new(arg.span(), error_message.clone())),
                    },
                    _ => Err(syn::Error::new(arg.span(), error_message.clone())),
                }
            }
            _ => Err(syn::Error::new(args.span(), error_message.clone())),
        }
    }

    fn get_type_for_deserialize_from_result_args(
        args: &PathArguments,
        expected_type: &str,
    ) -> syn::Result<NativeOutputParams> {
        let error_message = format!("Return type should be {expected_type}");
        match args {
            syn::PathArguments::AngleBracketed(args) => {
                let arg = args
                    .args
                    .first()
                    .ok_or(syn::Error::new(args.span(), error_message.clone()))?;
                match arg {
                    syn::GenericArgument::Type(tp) => Self::get_type_from_possible_dyn_type(tp),
                    _ => Err(syn::Error::new(arg.span(), error_message.clone())),
                }
            }
            _ => Err(syn::Error::new(args.span(), error_message.clone())),
        }
    }

    fn get_type_from_possible_dyn_type(tp: &Type) -> syn::Result<NativeOutputParams> {
        match tp {
            Type::Path(tp) => {
                let segs = &tp.path.segments;
                let seg = segs.last().ok_or(syn::Error::new(
                    tp.span(),
                    "Type path does not have a segment",
                ))?;
                let ident = &seg.ident;
                if ident.to_string() == "Rc"
                    || ident.to_string() == "Arc"
                    || ident.to_string() == "Box"
                {
                    if let Some(dyn_path) = Self::get_dyn_type_for_deserialize(&seg.arguments) {
                        let original_type = tp.path.clone();
                        let mut dynamic_container_path = tp.path.clone();
                        let last_seg = dynamic_container_path.segments.last_mut().unwrap();
                        last_seg.arguments = syn::PathArguments::None;
                        Ok(NativeOutputParams {
                            type_path: dyn_path,
                            original_type,
                            dynamic_container_path: Some(dynamic_container_path),
                        })
                    } else {
                        Ok(NativeOutputParams {
                            type_path: tp.path.clone(),
                            original_type: tp.path.clone(),
                            dynamic_container_path: None,
                        })
                    }
                } else {
                    Ok(NativeOutputParams {
                        type_path: tp.path.clone(),
                        original_type: tp.path.clone(),
                        dynamic_container_path: None,
                    })
                }
            }
            _ => Err(syn::Error::new(tp.span(), "Type::Path is expected")),
        }
    }

    fn get_dyn_type_for_deserialize(args: &PathArguments) -> Option<Path> {
        match args {
            syn::PathArguments::AngleBracketed(args) => {
                if args.args.is_empty() {
                    return None;
                }
                let arg = args.args.first().unwrap();

                match arg {
                    syn::GenericArgument::Type(tp) => match tp {
                        Type::TraitObject(to) => {
                            let type_param_bound = to.bounds.first().unwrap();
                            match type_param_bound {
                                syn::TypeParamBound::Trait(trait_bound) => {
                                    let mut path = trait_bound.path.clone();
                                    let last = path.segments.last_mut().unwrap();
                                    last.ident = format_ident!("Native{}", last.ident);
                                    Some(path)
                                }
                                _ => None,
                            }
                        }
                        _ => None,
                    },
                    _ => None,
                }
            }
            _ => None,
        }
    }

    fn imports(&self) -> proc_macro2::TokenStream {
        let mut imports = quote! {};
        if !self.without_imports {
            imports.extend(quote! {
                use cubenativeutils::wrappers::inner_types::InnerTypes;
                use cubenativeutils::wrappers::object::NativeStruct;
            });
        }
        imports
    }

    fn original_trait(&self) -> proc_macro2::TokenStream {
        let service_ident = &self.ident;
        let methods = self
            .methods
            .iter()
            .map(|m| m.original_method())
            .collect::<Vec<_>>();
        // TODO Supertraits
        let static_data_method = self.static_data_method_def();
        quote! {
            pub trait #service_ident {
                #( #methods )*
                fn as_any(self: Rc<Self>) -> Rc<dyn Any>;
                #static_data_method
            }
        }
    }

    fn static_data_method_def(&self) -> proc_macro2::TokenStream {
        if let Some(static_data_type) = &self.static_data_type {
            quote! {
                fn static_data(&self) -> &#static_data_type;
            }
        } else {
            proc_macro2::TokenStream::new()
        }
    }

    fn static_data_method_impl(&self) -> proc_macro2::TokenStream {
        if let Some(static_data_type) = &self.static_data_type {
            quote! {
                fn static_data(&self) -> &#static_data_type {
                    &self.static_data
                }
            }
        } else {
            proc_macro2::TokenStream::new()
        }
    }

    fn struct_body(&self) -> proc_macro2::TokenStream {
        let struct_ident = self.struct_ident();
        if let Some(static_data_type) = &self.static_data_type {
            quote! {
                pub struct #struct_ident<IT:InnerTypes> {
                    native_object: NativeObjectHandle<IT>,
                    static_data: #static_data_type,
                }
            }
        } else {
            quote! {
                pub struct #struct_ident<IT:InnerTypes> {
                    native_object: NativeObjectHandle<IT>,
                }
            }
        }
    }

    fn struct_ident(&self) -> Ident {
        format_ident!("Native{}", &self.ident)
    }

    fn struct_impl(&self) -> proc_macro2::TokenStream {
        let struct_ident = self.struct_ident();
        let struct_name = struct_ident.to_string();
        let has_required_fields = self.methods.iter().any(|m| !m.is_optional());
        let required_field_check = if has_required_fields {
            let checks = self
                .methods
                .iter()
                .map(|m| m.required_field_check(&struct_name))
                .collect_vec();
            quote! {
                let native_struct = native_object.to_struct()?;
                #( #checks )*
            }
        } else {
            quote! {}
        };
        if let Some(static_data_type) = &self.static_data_type {
            quote! {
                impl<IT: InnerTypes> #struct_ident<IT> {
                    pub fn try_new(native_object: NativeObjectHandle<IT>) -> Result<Self, CubeError> {
                        let static_data = #static_data_type::from_native(native_object.clone())?;
                        #required_field_check
                        Ok(Self {native_object, static_data} )
                    }
                    pub fn native_object(&self) -> &NativeObjectHandle<IT> {
                        &self.native_object
                    }
                }
            }
        } else {
            quote! {
                impl<IT: InnerTypes> #struct_ident<IT> {
                    pub fn try_new(native_object: NativeObjectHandle<IT>) -> Result<Self, CubeError> {
                        #required_field_check
                        Ok(Self {native_object} )
                    }
                    pub fn native_object(&self) -> &NativeObjectHandle<IT> {
                        &self.native_object
                    }
                }
            }
        }
    }

    fn struct_bridge_impl(&self) -> proc_macro2::TokenStream {
        let service_ident = &self.ident;
        let struct_ident = self.struct_ident();
        let methods = self
            .methods
            .iter()
            .map(|m| m.method_impl())
            .collect::<Vec<_>>();
        let static_data_method = self.static_data_method_impl();
        quote! {


            impl<IT:InnerTypes> #service_ident for #struct_ident<IT> {
                #( #methods )*
                fn as_any(self: Rc<Self>) -> Rc<dyn Any> {
                    self.clone()
                }
                #static_data_method
            }
        }
    }

    fn serialization_impl(&self) -> proc_macro2::TokenStream {
        let struct_ident = self.struct_ident();
        quote! {
            impl<IT: InnerTypes> NativeSerialize<IT> for #struct_ident<IT> {

                fn to_native(&self, _context: NativeContextHolder<IT>) -> Result<NativeObjectHandle<IT>, CubeError> {
                    Ok(self.native_object.clone())
                }
            }

            impl<IT: InnerTypes> NativeDeserialize<IT> for #struct_ident<IT> {

                fn from_native(native_object: NativeObjectHandle<IT>) -> Result<Self, CubeError> {
                    Self::try_new(native_object)
                }
            }
        }
    }

    fn meta_fn_ident(&self) -> Ident {
        let snake = pascal_to_snake_case(&self.ident.to_string());
        format_ident!("{}_bridge_fields_meta", snake)
    }

    fn meta_impl(&self) -> proc_macro2::TokenStream {
        let meta_fn = self.meta_fn_ident();
        let trait_entries = self
            .methods
            .iter()
            .map(|m| m.field_meta_entry())
            .collect::<Vec<_>>();
        let static_extension = match (&self.static_data_type, self.with_static_meta) {
            (Some(static_data_type), true) => quote! {
                v.extend(
                    <#static_data_type>::static_fields_meta()
                        .iter()
                        .copied(),
                );
            },
            _ => quote! {},
        };
        quote! {
            pub fn #meta_fn() -> Vec<cubenativeutils::wrappers::bridge_meta::BridgeFieldMeta> {
                let mut v: Vec<cubenativeutils::wrappers::bridge_meta::BridgeFieldMeta> = vec![
                    #( #trait_entries ),*
                ];
                #static_extension
                v
            }
        }
    }
}

impl NativeMethod {
    fn original_method(&self) -> proc_macro2::TokenStream {
        let &Self {
            ident,
            args,
            output,
            method_params,
            ..
        } = &self;
        if method_params.is_optional {
            let has_ident = format_ident!("has_{}", ident);

            quote! {
                fn #ident(#( #args ),*) #output;
                fn #has_ident(&self) -> Result<bool, CubeError>;
            }
        } else {
            quote! {
                fn #ident(#( #args ),*) #output;
            }
        }
    }

    fn required_field_check(&self, struct_name: &str) -> proc_macro2::TokenStream {
        let &Self { method_params, .. } = &self;
        let js_method_name = method_params
            .custom_name
            .clone()
            .unwrap_or_else(|| self.camel_case_name());
        if method_params.is_optional {
            quote! {}
        } else {
            quote! {
               if !native_struct.has_field(#js_method_name)? {
                   return Err(CubeError::internal(format!("Field {} is required for {}", #js_method_name, #struct_name)));
               }
            }
        }
    }

    fn is_optional(&self) -> bool {
        self.method_params.is_optional
    }

    fn method_impl(&self) -> proc_macro2::TokenStream {
        let &Self {
            ident,
            args,
            typed_args,
            output,
            output_params,
            method_params,
            ..
        } = &self;
        let js_args_set = typed_args
            .iter()
            .map(|arg| Self::js_agr_set(&arg.ident, &arg.downcast_type_path))
            .collect::<Vec<_>>();
        let js_method_name = method_params
            .custom_name
            .clone()
            .unwrap_or_else(|| self.camel_case_name());

        let deseralization = Self::deserialization_impl(&output_params, method_params.is_vec);

        match method_params.method_type {
            NativeMethodType::Call => {
                if !method_params.is_optional {
                    quote! {
                        fn #ident(#( #args ),*) #output {
                            let context_holder = NativeContextHolder::<IT>::new(self.native_object.get_context());
                            let args = vec![#( #js_args_set ),*];


                            let res = self.native_object.to_struct()?
                                .call_method(
                                    #js_method_name,
                                    args
                                )?;
                            Ok(#deseralization)
                        }
                    }
                } else {
                    let has_ident = format_ident!("has_{}", ident);
                    quote! {
                        fn #ident(#( #args ),*) #output {
                            let context_holder = NativeContextHolder::<IT>::new(self.native_object.get_context());
                            let native_struct = self.native_object.to_struct()?;
                            if native_struct.has_field(#js_method_name)? {
                                let args = vec![#( #js_args_set ),*];


                                let res = self.native_object.to_struct()?
                                    .call_method(
                                        #js_method_name,
                                        args
                                    )?;
                                if res.is_null()? || res.is_undefined()? {
                                    return Ok(None);
                                }
                                Ok(Some(#deseralization))
                            } else {
                                Ok(None)
                            }
                        }
                        fn #has_ident(&self) -> Result<bool, CubeError> {
                            let context_holder = NativeContextHolder::<IT>::new(self.native_object.get_context());
                            let native_struct = self.native_object.to_struct()?;
                            native_struct.has_field(#js_method_name)
                        }
                    }
                }
            }
            NativeMethodType::Getter => {
                if !method_params.is_optional {
                    quote! {
                        fn #ident(#( #args ),*) #output {
                            let res = self.native_object.to_struct()?
                                .get_field(
                                    #js_method_name,
                                )?;

                            Ok(#deseralization)
                        }
                    }
                } else {
                    let has_ident = format_ident!("has_{}", ident);
                    quote! {
                        fn #ident(#( #args ),*) #output {
                            let native_struct = self.native_object.to_struct()?;
                            if native_struct.has_field(#js_method_name)? {
                                let res = native_struct.get_field(#js_method_name)?;
                                Ok(Some(#deseralization))
                            } else {
                                Ok(None)
                            }
                        }

                        fn #has_ident(&self) -> Result<bool, CubeError> {
                            let context_holder = NativeContextHolder::<IT>::new(self.native_object.get_context());
                            let native_struct = self.native_object.to_struct()?;
                            native_struct.has_field(#js_method_name)
                        }
                    }
                }
            }
        }
    }

    fn deserialization_impl(
        output_params: &NativeOutputParams,
        is_vec: bool,
    ) -> proc_macro2::TokenStream {
        let output_type = &output_params.type_path;

        let single_deserialization = if let Some(dynamic_container_path) =
            &output_params.dynamic_container_path
        {
            quote! {
                #dynamic_container_path::new(NativeDeserializer::deserialize::<IT, #output_type<IT>>(res)?)
            }
        } else {
            quote! {
                NativeDeserializer::deserialize::<IT, #output_type>(res)?
            }
        };

        if is_vec {
            let original_type = &output_params.original_type;
            quote! {
                res.into_array()?.to_vec()?.into_iter().map(|res| -> Result<#original_type, CubeError> {
                    let r = #single_deserialization;
                    Ok(r)
                }).collect::<Result<Vec<_>, _>>()?
            }
        } else {
            single_deserialization
        }
    }

    fn js_agr_set(arg: &Ident, downcast_type_path: &Option<Path>) -> proc_macro2::TokenStream {
        if let Some(downcast_type_path) = downcast_type_path {
            quote! {
                if let Some(arg) = #arg.as_any().downcast_ref::<#downcast_type_path<IT>>() {
                    arg.to_native(context_holder.clone())?
                } else {
                    return Err(CubeError::internal(format!("Cannot dowcast arg to native type")))
                }
            }
        } else {
            quote! {
                #arg.to_native(context_holder.clone())?
            }
        }
    }

    fn camel_case_name(&self) -> String {
        let name = self.ident.to_string();
        let worlds = name.split('_');
        let res = worlds
            .clone()
            .take(1)
            .map(|s| s.to_string())
            .chain(worlds.skip(1).map(|s| Self::uppercase(s)))
            .join("");
        res
    }

    fn uppercase(name: &str) -> String {
        let mut c = name.chars();
        match c.next() {
            None => String::new(),
            Some(f) => f.to_uppercase().collect::<String>() + c.as_str(),
        }
    }
}

impl ToTokens for NativeService {
    fn to_tokens(&self, tokens: &mut proc_macro2::TokenStream) {
        tokens.extend(vec![
            self.imports(),
            self.original_trait(),
            self.struct_body(),
            self.struct_impl(),
            self.struct_bridge_impl(),
            self.serialization_impl(),
            self.meta_impl(),
        ]);
    }
}

// Naive PascalCase -> snake_case for trait identifiers used to derive the
// generated `<name>_bridge_fields_meta` free function. Treats every uppercase
// character as a word boundary, so `HTTPSomething` becomes `h_t_t_p_something`.
// Bridge trait names in this codebase do not use consecutive uppercase
// acronyms; revisit if that ever changes.
fn pascal_to_snake_case(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 4);
    for (i, ch) in name.chars().enumerate() {
        if ch.is_uppercase() {
            if i != 0 {
                out.push('_');
            }
            for low in ch.to_lowercase() {
                out.push(low);
            }
        } else {
            out.push(ch);
        }
    }
    out
}

impl NativeMethod {
    fn field_meta_entry(&self) -> proc_macro2::TokenStream {
        let name_str = self.ident.to_string();
        let js_name = self
            .method_params
            .custom_name
            .clone()
            .unwrap_or_else(|| self.camel_case_name());
        let kind_token = match self.method_params.method_type {
            NativeMethodType::Call => quote! {
                cubenativeutils::wrappers::bridge_meta::BridgeFieldKind::Call
            },
            NativeMethodType::Getter => quote! {
                cubenativeutils::wrappers::bridge_meta::BridgeFieldKind::Field
            },
        };
        let optional = self.method_params.is_optional;
        let vec = self.method_params.is_vec;
        quote! {
            cubenativeutils::wrappers::bridge_meta::BridgeFieldMeta {
                name: #name_str,
                js_name: #js_name,
                kind: #kind_token,
                optional: #optional,
                vec: #vec,
            }
        }
    }
}

#[proc_macro_derive(NativeBridgeStatic, attributes(nbridge_static))]
pub fn derive_native_bridge_static(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    let struct_ident = input.ident.clone();
    let entries = match collect_static_field_meta_entries(&input) {
        Ok(entries) => entries,
        Err(e) => return e.to_compile_error().into(),
    };
    let expanded = quote! {
        impl #struct_ident {
            pub fn static_fields_meta() -> &'static [cubenativeutils::wrappers::bridge_meta::BridgeFieldMeta] {
                static FIELDS: &[cubenativeutils::wrappers::bridge_meta::BridgeFieldMeta] = &[
                    #( #entries ),*
                ];
                FIELDS
            }
        }
    };
    TokenStream::from(expanded)
}

fn collect_static_field_meta_entries(
    input: &DeriveInput,
) -> syn::Result<Vec<proc_macro2::TokenStream>> {
    let data = match &input.data {
        Data::Struct(d) => d,
        _ => {
            return Err(syn::Error::new(
                input.span(),
                "NativeBridgeStatic can only be derived for structs",
            ))
        }
    };
    let fields = match &data.fields {
        Fields::Named(named) => &named.named,
        _ => {
            return Err(syn::Error::new(
                input.span(),
                "NativeBridgeStatic requires a struct with named fields",
            ))
        }
    };

    let mut entries = Vec::new();
    for field in fields {
        let ident = field.ident.as_ref().unwrap();
        let name_str = ident.to_string();
        let mut js_name: Option<String> = None;
        let mut skip = false;
        for attr in &field.attrs {
            if attr.path().is_ident("serde") {
                // Best-effort: serde supports many options with `= value` shapes
                // (e.g. `default = "fn"`) that parse_nested_meta cannot pass
                // through to our callback unchanged, so we swallow errors and
                // pick up only the `rename = "..."` shape we care about.
                let _ = attr.parse_nested_meta(|meta| {
                    if meta.path.is_ident("rename") {
                        js_name = Some(meta.value()?.parse::<LitStr>()?.value());
                    }
                    Ok(())
                });
            }
            if attr.path().is_ident("nbridge_static") {
                attr.parse_nested_meta(|meta| {
                    if meta.path.is_ident("skip") {
                        skip = true;
                        Ok(())
                    } else {
                        Err(meta.error("unknown nbridge_static option (expected `skip`)"))
                    }
                })?;
            }
        }
        if skip {
            continue;
        }
        let js_name = js_name.unwrap_or_else(|| name_str.clone());
        let optional = field_is_optional(&field.ty);
        let vec = field_is_vec_or_optional_vec(&field.ty);
        entries.push(quote! {
            cubenativeutils::wrappers::bridge_meta::BridgeFieldMeta {
                name: #name_str,
                js_name: #js_name,
                kind: cubenativeutils::wrappers::bridge_meta::BridgeFieldKind::Static,
                optional: #optional,
                vec: #vec,
            }
        });
    }
    Ok(entries)
}

fn field_is_optional(ty: &Type) -> bool {
    if let Type::Path(tp) = ty {
        if let Some(seg) = tp.path.segments.last() {
            return seg.ident == "Option";
        }
    }
    false
}

fn field_is_vec_or_optional_vec(ty: &Type) -> bool {
    if let Type::Path(tp) = ty {
        if let Some(seg) = tp.path.segments.last() {
            if seg.ident == "Vec" {
                return true;
            }
            if seg.ident == "Option" {
                if let PathArguments::AngleBracketed(inner) = &seg.arguments {
                    if let Some(syn::GenericArgument::Type(inner_ty)) = inner.args.first() {
                        if let Type::Path(itp) = inner_ty {
                            if let Some(iseg) = itp.path.segments.last() {
                                return iseg.ident == "Vec";
                            }
                        }
                    }
                }
            }
        }
    }
    false
}

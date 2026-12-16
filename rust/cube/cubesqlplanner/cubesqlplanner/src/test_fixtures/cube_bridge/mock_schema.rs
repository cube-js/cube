use crate::cube_bridge::access_policy_definition::AccessPolicyDefinition;
use crate::planner::access_policy::ModelAccessPolicies;
use crate::test_fixtures::cube_bridge::yaml::YamlSchema;
use crate::test_fixtures::cube_bridge::{
    MockAccessPolicyDefinition, MockBaseTools, MockCubeDefinition, MockCubeEvaluator,
    MockDimensionDefinition, MockDriverTools, MockGranularityDefinition, MockJoinGraph,
    MockJoinItemDefinition, MockMeasureDefinition, MockPreAggregationDescription,
    MockSegmentDefinition, MockViewFilterDefinition,
};
use cubenativeutils::CubeError;
use std::collections::HashMap;
use std::rc::Rc;

#[derive(Clone)]
pub struct MockSchema {
    cubes: HashMap<String, MockCube>,
    access_policies: Vec<MockAccessPolicyDefinition>,
}

#[derive(Clone)]
pub struct MockCube {
    pub definition: MockCubeDefinition,
    pub measures: HashMap<String, Rc<MockMeasureDefinition>>,
    pub dimensions: HashMap<String, Rc<MockDimensionDefinition>>,
    pub segments: HashMap<String, Rc<MockSegmentDefinition>>,
    pub pre_aggregations: Vec<(String, Rc<MockPreAggregationDescription>)>,
    /// Outer key = dimension_name, inner key = granularity_name
    pub granularities: HashMap<String, HashMap<String, Rc<MockGranularityDefinition>>>,
}

impl MockSchema {
    pub fn from_yaml(yaml: &str) -> Result<Self, CubeError> {
        let yaml_schema: YamlSchema = serde_yaml::from_str(yaml)
            .map_err(|e| CubeError::user(format!("Failed to parse YAML: {}", e)))?;
        yaml_schema.build()
    }

    /// Loads schema from a YAML file in the test fixtures directory
    ///
    /// The path is relative to `src/test_fixtures/schemas/yaml_files/`.
    /// For example, `"common/visitors.yaml"` loads from
    /// `src/test_fixtures/schemas/yaml_files/common/visitors.yaml`.
    ///
    /// Panics if the file cannot be read or parsed.
    pub fn from_yaml_file(relative_path: &str) -> Self {
        let manifest_dir = env!("CARGO_MANIFEST_DIR");
        let full_path = format!(
            "{}/src/test_fixtures/schemas/yaml_files/{}",
            manifest_dir, relative_path
        );

        let yaml = std::fs::read_to_string(&full_path)
            .unwrap_or_else(|e| panic!("Failed to read YAML fixture '{}': {}", relative_path, e));

        Self::from_yaml(&yaml).unwrap_or_else(|e| {
            panic!(
                "Failed to parse YAML fixture '{}': {}",
                relative_path, e.message
            )
        })
    }

    pub fn only_pre_aggregations(&self, names: &[&str]) -> Self {
        let cubes = self
            .cubes
            .iter()
            .map(|(cube_name, cube)| {
                let filtered = MockCube {
                    pre_aggregations: cube
                        .pre_aggregations
                        .iter()
                        .filter(|(name, _)| names.contains(&name.as_str()))
                        .cloned()
                        .collect(),
                    ..cube.clone()
                };
                (cube_name.clone(), filtered)
            })
            .collect();
        Self {
            cubes,
            access_policies: self.access_policies.clone(),
        }
    }

    pub fn add_access_policy(&mut self, policy: MockAccessPolicyDefinition) {
        self.access_policies.push(policy);
    }

    pub fn access_policies_for_cube(&self, cube_name: &str) -> Vec<Rc<dyn AccessPolicyDefinition>> {
        self.access_policies
            .iter()
            .filter(|policy| policy.static_data().cube_name == cube_name)
            .map(|policy| Rc::new(policy.clone()) as Rc<dyn AccessPolicyDefinition>)
            .collect()
    }

    pub fn create_access_policies(&self) -> Result<ModelAccessPolicies, CubeError> {
        let definitions = self
            .access_policies
            .iter()
            .map(|policy| Rc::new(policy.clone()) as Rc<dyn AccessPolicyDefinition>)
            .collect::<Vec<_>>();
        ModelAccessPolicies::try_new(&definitions)
    }

    /// Every dimension, measure and segment of a cube or view, by its own name.
    pub fn member_names(&self, cube_name: &str) -> Vec<String> {
        self.cubes
            .get(cube_name)
            .map(|cube| {
                let mut names = cube
                    .dimensions
                    .keys()
                    .chain(cube.measures.keys())
                    .chain(cube.segments.keys())
                    .cloned()
                    .collect::<Vec<_>>();
                names.sort();
                names
            })
            .unwrap_or_default()
    }

    pub fn get_cube(&self, name: &str) -> Option<&MockCube> {
        self.cubes.get(name)
    }

    pub fn get_dimension(
        &self,
        cube_name: &str,
        dimension_name: &str,
    ) -> Option<Rc<MockDimensionDefinition>> {
        self.cubes
            .get(cube_name)
            .and_then(|cube| cube.dimensions.get(dimension_name).cloned())
    }

    pub fn get_measure(
        &self,
        cube_name: &str,
        measure_name: &str,
    ) -> Option<Rc<MockMeasureDefinition>> {
        self.cubes
            .get(cube_name)
            .and_then(|cube| cube.measures.get(measure_name).cloned())
    }

    pub fn get_segment(
        &self,
        cube_name: &str,
        segment_name: &str,
    ) -> Option<Rc<MockSegmentDefinition>> {
        self.cubes
            .get(cube_name)
            .and_then(|cube| cube.segments.get(segment_name).cloned())
    }

    pub fn get_granularity(
        &self,
        cube_name: &str,
        dimension_name: &str,
        granularity_name: &str,
    ) -> Option<Rc<MockGranularityDefinition>> {
        self.cubes
            .get(cube_name)
            .and_then(|cube| cube.granularities.get(dimension_name))
            .and_then(|grans| grans.get(granularity_name).cloned())
    }

    pub fn get_pre_aggregation(
        &self,
        cube_name: &str,
        pre_aggregation_name: &str,
    ) -> Option<Rc<MockPreAggregationDescription>> {
        self.cubes.get(cube_name).and_then(|cube| {
            cube.pre_aggregations
                .iter()
                .find(|(name, _)| name == pre_aggregation_name)
                .map(|(_, desc)| desc.clone())
        })
    }

    pub fn get_pre_aggregations_for_cube(
        &self,
        cube_name: &str,
    ) -> Option<Vec<(String, Rc<MockPreAggregationDescription>)>> {
        self.cubes
            .get(cube_name)
            .map(|cube| cube.pre_aggregations.clone())
    }

    pub fn cube_names(&self) -> Vec<&String> {
        self.cubes.keys().collect()
    }

    pub fn create_evaluator(self) -> Rc<MockCubeEvaluator> {
        let mut primary_keys = std::collections::HashMap::new();

        for (cube_name, cube) in &self.cubes {
            let mut pk_dimensions = Vec::new();

            for (dim_name, dimension) in &cube.dimensions {
                if dimension.static_data().primary_key == Some(true) {
                    pk_dimensions.push(dim_name.clone());
                }
            }

            pk_dimensions.sort();

            if !pk_dimensions.is_empty() {
                primary_keys.insert(cube_name.clone(), pk_dimensions);
            }
        }

        Rc::new(MockCubeEvaluator::with_primary_keys(self, primary_keys))
    }

    #[allow(dead_code)]
    pub fn create_base_tools(&self) -> Result<MockBaseTools, CubeError> {
        self.create_base_tools_with_timezone("UTC".to_string())
    }

    pub fn create_base_tools_with_timezone(
        &self,
        timezone: String,
    ) -> Result<MockBaseTools, CubeError> {
        let join_graph = Rc::new(self.create_join_graph()?);
        let driver_tools = Rc::new(MockDriverTools::with_timezone(timezone));

        // Build cube_members map from schema
        let mut cube_members = HashMap::new();
        for (cube_name, cube) in &self.cubes {
            let mut members = Vec::new();

            // Add all dimensions
            for dim_name in cube.dimensions.keys() {
                members.push(format!("{}.{}", cube_name, dim_name));
            }

            // Add all measures
            for measure_name in cube.measures.keys() {
                members.push(format!("{}.{}", cube_name, measure_name));
            }

            // Add all segments
            for segment_name in cube.segments.keys() {
                members.push(format!("{}.{}", cube_name, segment_name));
            }

            cube_members.insert(cube_name.clone(), members);
        }

        let result = MockBaseTools::builder()
            .join_graph(join_graph)
            .driver_tools(driver_tools)
            .cube_members(cube_members)
            .build();
        Ok(result)
    }

    pub fn create_base_tools_with_driver(
        &self,
        driver_tools: MockDriverTools,
    ) -> Result<MockBaseTools, CubeError> {
        let join_graph = Rc::new(self.create_join_graph()?);
        let driver_tools = Rc::new(driver_tools);

        let mut cube_members = HashMap::new();
        for (cube_name, cube) in &self.cubes {
            let mut members = Vec::new();
            for dim_name in cube.dimensions.keys() {
                members.push(format!("{}.{}", cube_name, dim_name));
            }
            for measure_name in cube.measures.keys() {
                members.push(format!("{}.{}", cube_name, measure_name));
            }
            for segment_name in cube.segments.keys() {
                members.push(format!("{}.{}", cube_name, segment_name));
            }
            cube_members.insert(cube_name.clone(), members);
        }

        let result = MockBaseTools::builder()
            .join_graph(join_graph)
            .driver_tools(driver_tools)
            .cube_members(cube_members)
            .build();
        Ok(result)
    }

    #[allow(dead_code)]
    pub fn create_evaluator_with_primary_keys(
        self,
        primary_keys: std::collections::HashMap<String, Vec<String>>,
    ) -> Rc<MockCubeEvaluator> {
        Rc::new(MockCubeEvaluator::with_primary_keys(self, primary_keys))
    }

    #[allow(dead_code)]
    pub fn create_join_graph(&self) -> Result<MockJoinGraph, CubeError> {
        let cubes: Vec<Rc<MockCubeDefinition>> = self
            .cubes
            .values()
            .map(|mock_cube| Rc::new(mock_cube.definition.clone()))
            .collect();

        let mut primary_keys = HashMap::new();
        for (cube_name, cube) in &self.cubes {
            let mut pk_dimensions = Vec::new();
            for (dim_name, dimension) in &cube.dimensions {
                if dimension.static_data().primary_key == Some(true) {
                    pk_dimensions.push(dim_name.clone());
                }
            }
            pk_dimensions.sort();
            if !pk_dimensions.is_empty() {
                primary_keys.insert(cube_name.clone(), pk_dimensions);
            }
        }

        let evaluator = MockCubeEvaluator::with_primary_keys(self.clone(), primary_keys);

        let mut join_graph = MockJoinGraph::new();
        join_graph.compile(&cubes, &evaluator)?;

        Ok(join_graph)
    }

    #[allow(dead_code)]
    pub fn create_evaluator_with_join_graph(self) -> Result<Rc<MockCubeEvaluator>, CubeError> {
        let mut primary_keys = HashMap::new();
        for (cube_name, cube) in &self.cubes {
            let mut pk_dimensions = Vec::new();
            for (dim_name, dimension) in &cube.dimensions {
                if dimension.static_data().primary_key == Some(true) {
                    pk_dimensions.push(dim_name.clone());
                }
            }
            pk_dimensions.sort();
            if !pk_dimensions.is_empty() {
                primary_keys.insert(cube_name.clone(), pk_dimensions);
            }
        }

        let join_graph = self.create_join_graph()?;

        Ok(Rc::new(MockCubeEvaluator::with_join_graph(
            self,
            primary_keys,
            join_graph,
        )))
    }
}

pub struct MockSchemaBuilder {
    cubes: HashMap<String, MockCube>,
}

impl MockSchemaBuilder {
    pub fn new() -> Self {
        Self {
            cubes: HashMap::new(),
        }
    }

    pub fn add_cube(self, name: impl Into<String>) -> MockCubeBuilder {
        MockCubeBuilder {
            schema_builder: self,
            cube_name: name.into(),
            cube_definition: None,
            measures: HashMap::new(),
            dimensions: HashMap::new(),
            segments: HashMap::new(),
            pre_aggregations: Vec::new(),
            granularities: HashMap::new(),
            joins: Vec::new(),
        }
    }

    pub fn add_view(self, name: impl Into<String>) -> MockViewBuilder {
        MockViewBuilder {
            schema_builder: self,
            view_name: name.into(),
            view_cubes: Vec::new(),
            measures: HashMap::new(),
            dimensions: HashMap::new(),
            segments: HashMap::new(),
            pre_aggregations: Vec::new(),
            default_filters: Vec::new(),
            granularities: HashMap::new(),
        }
    }

    pub fn build(self) -> MockSchema {
        MockSchema {
            cubes: self.cubes,
            access_policies: Vec::new(),
        }
    }
}

impl Default for MockSchemaBuilder {
    fn default() -> Self {
        Self::new()
    }
}

pub struct MockCubeBuilder {
    schema_builder: MockSchemaBuilder,
    cube_name: String,
    cube_definition: Option<MockCubeDefinition>,
    measures: HashMap<String, Rc<MockMeasureDefinition>>,
    dimensions: HashMap<String, Rc<MockDimensionDefinition>>,
    segments: HashMap<String, Rc<MockSegmentDefinition>>,
    pre_aggregations: Vec<(String, Rc<MockPreAggregationDescription>)>,
    granularities: HashMap<String, HashMap<String, Rc<MockGranularityDefinition>>>,
    #[allow(dead_code)]
    joins: Vec<MockJoinItemDefinition>,
}

impl MockCubeBuilder {
    pub fn cube_name(&self) -> String {
        self.cube_name.clone()
    }

    pub fn cube_def(mut self, definition: MockCubeDefinition) -> Self {
        self.cube_definition = Some(definition);
        self
    }

    pub fn add_dimension(
        mut self,
        name: impl Into<String>,
        definition: MockDimensionDefinition,
    ) -> Self {
        self.dimensions.insert(name.into(), Rc::new(definition));
        self
    }

    pub fn add_measure(
        mut self,
        name: impl Into<String>,
        definition: MockMeasureDefinition,
    ) -> Self {
        self.measures.insert(name.into(), Rc::new(definition));
        self
    }

    pub fn add_segment(
        mut self,
        name: impl Into<String>,
        definition: MockSegmentDefinition,
    ) -> Self {
        self.segments.insert(name.into(), Rc::new(definition));
        self
    }

    pub fn add_pre_aggregation(
        mut self,
        name: impl Into<String>,
        definition: MockPreAggregationDescription,
    ) -> Self {
        self.pre_aggregations
            .push((name.into(), Rc::new(definition)));
        self
    }

    pub fn add_granularity(
        mut self,
        dimension_name: &str,
        granularity_name: &str,
        definition: MockGranularityDefinition,
    ) -> Self {
        self.granularities
            .entry(dimension_name.to_string())
            .or_default()
            .insert(granularity_name.to_string(), Rc::new(definition));
        self
    }

    #[allow(dead_code)]
    pub fn add_join(mut self, definition: MockJoinItemDefinition) -> Self {
        self.joins.push(definition);
        self
    }

    pub fn finish_cube(mut self) -> MockSchemaBuilder {
        let cube_def = self.cube_definition.unwrap_or_else(|| {
            MockCubeDefinition::builder()
                .name(self.cube_name.clone())
                .sql_table(format!("public.{}", self.cube_name))
                .build()
        });

        let cube = MockCube {
            definition: cube_def,
            measures: self.measures,
            dimensions: self.dimensions,
            segments: self.segments,
            pre_aggregations: self.pre_aggregations,
            granularities: self.granularities,
        };

        self.schema_builder.cubes.insert(self.cube_name, cube);
        self.schema_builder
    }
}

#[derive(Default)]
pub struct ViewCube {
    pub join_path: String,
    pub includes: Vec<String>,
    /// `(member, alias)` pairs, added on top of `includes`.
    pub aliased_includes: Vec<(String, String)>,
    pub prefix: bool,
    /// Prefix of the members when `prefix` is set; defaults to the last segment of `join_path`.
    pub alias: Option<String>,
    pub dimension_remap: Option<HashMap<String, String>>,
}

pub struct MockViewBuilder {
    schema_builder: MockSchemaBuilder,
    view_name: String,
    view_cubes: Vec<ViewCube>,
    measures: HashMap<String, Rc<MockMeasureDefinition>>,
    dimensions: HashMap<String, Rc<MockDimensionDefinition>>,
    segments: HashMap<String, Rc<MockSegmentDefinition>>,
    pre_aggregations: Vec<(String, Rc<MockPreAggregationDescription>)>,
    default_filters: Vec<MockViewFilterDefinition>,
    granularities: HashMap<String, HashMap<String, Rc<MockGranularityDefinition>>>,
}

impl MockViewBuilder {
    pub fn add_granularity(
        mut self,
        dimension_name: &str,
        granularity_name: &str,
        definition: MockGranularityDefinition,
    ) -> Self {
        self.granularities
            .entry(dimension_name.to_string())
            .or_default()
            .insert(granularity_name.to_string(), Rc::new(definition));
        self
    }

    pub fn include_cube(self, join_path: impl Into<String>, includes: Vec<String>) -> Self {
        self.include_cube_with_prefix(join_path, includes, false)
    }

    pub fn include_cube_with_prefix(
        self,
        join_path: impl Into<String>,
        includes: Vec<String>,
        prefix: bool,
    ) -> Self {
        self.include_cube_with_aliases(join_path, includes, vec![], prefix)
    }

    pub fn include_cube_with_aliases(
        mut self,
        join_path: impl Into<String>,
        includes: Vec<String>,
        aliased_includes: Vec<(String, String)>,
        prefix: bool,
    ) -> Self {
        self.view_cubes.push(ViewCube {
            join_path: join_path.into(),
            includes,
            aliased_includes,
            prefix,
            ..Default::default()
        });
        self
    }

    pub fn include_view_cube(mut self, view_cube: ViewCube) -> Self {
        self.view_cubes.push(view_cube);
        self
    }

    pub fn add_dimension(
        mut self,
        name: impl Into<String>,
        definition: MockDimensionDefinition,
    ) -> Self {
        self.dimensions.insert(name.into(), Rc::new(definition));
        self
    }

    pub fn add_measure(
        mut self,
        name: impl Into<String>,
        definition: MockMeasureDefinition,
    ) -> Self {
        self.measures.insert(name.into(), Rc::new(definition));
        self
    }

    #[allow(dead_code)]
    pub fn add_segment(
        mut self,
        name: impl Into<String>,
        definition: MockSegmentDefinition,
    ) -> Self {
        self.segments.insert(name.into(), Rc::new(definition));
        self
    }

    pub fn add_pre_aggregation(
        mut self,
        name: impl Into<String>,
        definition: MockPreAggregationDescription,
    ) -> Self {
        self.pre_aggregations
            .push((name.into(), Rc::new(definition)));
        self
    }

    pub fn add_default_filter(mut self, filter: MockViewFilterDefinition) -> Self {
        self.default_filters.push(filter);
        self
    }

    // The cube a join path ends at, following each step through the joins of
    // the cube before it, so an aliased step leads to the cube it joins.
    fn join_path_target(cubes: &HashMap<String, MockCube>, parts: &[&str]) -> Option<String> {
        let mut current = parts.first()?.to_string();
        for part in &parts[1..] {
            current = match cubes
                .get(&current)
                .and_then(|cube| cube.definition.get_join(part))
            {
                Some(join) => join.static_data().name.clone(),
                None => part.to_string(),
            };
        }
        Some(current)
    }

    pub fn finish_view(mut self) -> MockSchemaBuilder {
        let mut all_dimensions = self.dimensions;
        let mut all_measures = self.measures;
        let mut all_segments = self.segments;
        let mut all_granularities = self.granularities;

        // Like the schema compiler, a shared dimension takes the type of the
        // first include's remap and the granularities every remap has.
        let shared_names = all_dimensions
            .iter()
            .filter(|(_, d)| d.static_data().shared == Some(true))
            .map(|(name, _)| name.clone())
            .collect::<Vec<_>>();
        for name in shared_names {
            let targets = self
                .view_cubes
                .iter()
                .filter_map(|view_cube| view_cube.dimension_remap.as_ref()?.get(&name).cloned())
                .map(|path| {
                    let parts = path.split('.').collect::<Vec<_>>();
                    let (member, cube_path) = parts.split_last().unwrap();
                    let cube_name =
                        Self::join_path_target(&self.schema_builder.cubes, cube_path).unwrap();
                    let cube = &self.schema_builder.cubes[&cube_name];
                    let dimension = cube.dimensions[*member].clone();
                    let granularities =
                        cube.granularities.get(*member).cloned().unwrap_or_default();
                    (path, dimension, granularities)
                })
                .collect::<Vec<_>>();
            let (_, dimension, granularities) = targets
                .first()
                .unwrap_or_else(|| panic!("Shared dimension '{}' is remapped by no include", name));
            let common = granularities
                .iter()
                .filter(|(g, _)| targets.iter().all(|(_, _, gs)| gs.contains_key(*g)))
                .map(|(g, d)| (g.clone(), d.clone()))
                .collect::<HashMap<_, _>>();
            if !common.is_empty() {
                all_granularities.insert(name.clone(), common);
            }
            all_dimensions.insert(
                name,
                Rc::new(
                    MockDimensionDefinition::builder()
                        .dimension_type(dimension.static_data().dimension_type.clone())
                        .shared(Some(true))
                        .build(),
                ),
            );
        }

        for view_cube in &self.view_cubes {
            let join_path_parts: Vec<&str> = view_cube.join_path.split('.').collect();
            let target_cube_name = join_path_parts.last().unwrap();
            let source_cube_name =
                Self::join_path_target(&self.schema_builder.cubes, &join_path_parts);

            if let Some(source_cube) = source_cube_name
                .as_ref()
                .and_then(|name| self.schema_builder.cubes.get(name))
            {
                let plain_includes: Vec<String> =
                    if view_cube.includes.is_empty() && view_cube.aliased_includes.is_empty() {
                        let mut all_members = Vec::new();
                        all_members.extend(source_cube.dimensions.keys().cloned());
                        all_members.extend(source_cube.measures.keys().cloned());
                        all_members.extend(source_cube.segments.keys().cloned());
                        all_members
                    } else {
                        view_cube.includes.clone()
                    };

                let member_prefix = view_cube.alias.as_deref().unwrap_or(target_cube_name);
                let make_view_name = |member_name: &str| -> String {
                    if view_cube.prefix {
                        format!("{}_{}", member_prefix, member_name)
                    } else {
                        member_name.to_string()
                    }
                };

                let members_to_include: Vec<(String, String)> = plain_includes
                    .into_iter()
                    .map(|member| {
                        let view_name = make_view_name(&member);
                        (member, view_name)
                    })
                    .chain(
                        view_cube
                            .aliased_includes
                            .iter()
                            .map(|(member, alias)| (member.clone(), make_view_name(alias))),
                    )
                    .collect();

                for (member_name, view_name) in &members_to_include {
                    if let Some(dimension) = source_cube.dimensions.get(member_name) {
                        let view_member_sql =
                            format!("{{{}.{}}}", view_cube.join_path, member_name);

                        if all_dimensions.contains_key(view_name) {
                            panic!(
                                "Duplicate member '{}' in view '{}'. Members must be unique.",
                                view_name, self.view_name
                            );
                        }

                        // Like the schema compiler, a view dimension re-exports
                        // the source's type, mask and granularities only.
                        if let Some(granularities) = source_cube.granularities.get(member_name) {
                            all_granularities.insert(view_name.clone(), granularities.clone());
                        }
                        all_dimensions.insert(
                            view_name.clone(),
                            Rc::new(
                                MockDimensionDefinition::builder()
                                    .dimension_type(dimension.static_data().dimension_type.clone())
                                    .sql(view_member_sql)
                                    .resolved_mask_sql_opt(dimension.raw_mask_sql())
                                    .included(Some(true))
                                    .dimension_remap(view_cube.dimension_remap.clone())
                                    .build(),
                            ),
                        );
                    }
                }

                for (member_name, view_name) in &members_to_include {
                    if let Some(measure) = source_cube.measures.get(member_name) {
                        let view_member_sql =
                            format!("{{{}.{}}}", view_cube.join_path, member_name);

                        if all_measures.contains_key(view_name) {
                            panic!(
                                "Duplicate member '{}' in view '{}'. Members must be unique.",
                                view_name, self.view_name
                            );
                        }

                        let original_type = &measure.static_data().measure_type;
                        let view_type = match original_type.as_str() {
                            "number" | "string" | "time" | "boolean" => original_type.clone(),
                            _ => "number".to_string(),
                        };
                        // A view member re-exports the source measure's
                        // multi_stage flag and order_by, so order_by templates
                        // are resolved in the view's cube context (where their
                        // referenced members may be absent), matching how view
                        // members are materialized in the schema compiler.
                        all_measures.insert(
                            view_name.clone(),
                            Rc::new(
                                MockMeasureDefinition::builder()
                                    .measure_type(view_type)
                                    .sql(view_member_sql)
                                    .multi_stage(measure.static_data().multi_stage)
                                    .order_by(measure.raw_order_by())
                                    .resolved_mask_sql_opt(measure.raw_mask_sql())
                                    .included(Some(true))
                                    .dimension_remap(view_cube.dimension_remap.clone())
                                    .build(),
                            ),
                        );
                    }
                }

                for (member_name, view_name) in &members_to_include {
                    if source_cube.segments.contains_key(member_name) {
                        let view_member_sql =
                            format!("{{{}.{}}}", view_cube.join_path, member_name);

                        if all_segments.contains_key(view_name) {
                            panic!(
                                "Duplicate member '{}' in view '{}'. Members must be unique.",
                                view_name, self.view_name
                            );
                        }

                        all_segments.insert(
                            view_name.clone(),
                            Rc::new(
                                MockSegmentDefinition::builder()
                                    .sql(view_member_sql)
                                    .build(),
                            ),
                        );
                    }
                }
            }
        }

        // Like the schema compiler, only multi-hop join paths land in the join
        // map: a direct cube needs no path to be reached. Note this is what makes
        // a root cube member of a view carry `Vector([cube])` rather than
        // `Single(cube)` - `collect_join_hints` enriches a hint into the prefix of
        // the path it sits on - and both forms are distinct join tree cache keys.
        //
        // The schema compiler fills the map in `CubeSymbols.prepareIncludes`,
        // inside the pass over `dimensions`, but it pushes the entry for an
        // included cube before looking at that cube's includes - so a cube
        // contributing no dimension still gets one. `customer_overview` includes
        // only measures from `customers.orders` and is mapped all the same.
        // Emitting one entry per view cube here matches that. What the compiler
        // does differently is evaluate the join path as a reference instead of
        // splitting the raw string, so a fixture would only diverge with a join
        // path that is not a literal.
        let join_map = self
            .view_cubes
            .iter()
            .map(|view_cube| {
                view_cube
                    .join_path
                    .split('.')
                    .map(|part| part.to_string())
                    .collect::<Vec<_>>()
            })
            .filter(|path| path.len() > 1)
            .collect::<Vec<_>>();

        let view_def = MockCubeDefinition::builder()
            .name(self.view_name.clone())
            .is_view(Some(true))
            .join_map(Some(join_map))
            .default_filters(self.default_filters)
            .build();

        let view_cube = MockCube {
            definition: view_def,
            measures: all_measures,
            dimensions: all_dimensions,
            segments: all_segments,
            pre_aggregations: self.pre_aggregations,
            granularities: all_granularities,
        };

        self.schema_builder.cubes.insert(self.view_name, view_cube);
        self.schema_builder
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cube_bridge::dimension_definition::DimensionDefinition;
    use crate::cube_bridge::measure_definition::MeasureDefinition;
    use crate::cube_bridge::segment_definition::SegmentDefinition;

    use crate::test_fixtures::cube_bridge::mock_compiled;

    #[test]
    fn test_basic_schema() {
        let schema = MockSchemaBuilder::new()
            .add_cube("users")
            .add_dimension(
                "id",
                MockDimensionDefinition::builder()
                    .dimension_type("number".to_string())
                    .sql("id".to_string())
                    .build(),
            )
            .add_dimension(
                "name",
                MockDimensionDefinition::builder()
                    .dimension_type("string".to_string())
                    .sql("name".to_string())
                    .build(),
            )
            .add_measure(
                "count",
                MockMeasureDefinition::builder()
                    .measure_type("count".to_string())
                    .sql("COUNT(*)".to_string())
                    .build(),
            )
            .finish_cube()
            .build();

        assert!(schema.get_cube("users").is_some());
        assert!(schema.get_dimension("users", "id").is_some());
        assert!(schema.get_dimension("users", "name").is_some());
        assert!(schema.get_measure("users", "count").is_some());
    }

    #[test]
    fn test_multiple_cubes() {
        let schema = MockSchemaBuilder::new()
            .add_cube("users")
            .add_dimension(
                "id",
                MockDimensionDefinition::builder()
                    .dimension_type("number".to_string())
                    .sql("id".to_string())
                    .build(),
            )
            .finish_cube()
            .add_cube("orders")
            .add_dimension(
                "id",
                MockDimensionDefinition::builder()
                    .dimension_type("number".to_string())
                    .sql("id".to_string())
                    .build(),
            )
            .add_measure(
                "total",
                MockMeasureDefinition::builder()
                    .measure_type("sum".to_string())
                    .sql("amount".to_string())
                    .build(),
            )
            .finish_cube()
            .build();

        assert_eq!(schema.cube_names().len(), 2);
        assert!(schema.get_cube("users").is_some());
        assert!(schema.get_cube("orders").is_some());
        assert!(schema.get_dimension("orders", "id").is_some());
        assert!(schema.get_measure("orders", "total").is_some());
    }

    #[test]
    fn test_cube_with_custom_definition() {
        let schema = MockSchemaBuilder::new()
            .add_cube("users")
            .cube_def(
                MockCubeDefinition::builder()
                    .name("users".to_string())
                    .sql_table("public.app_users".to_string())
                    .sql_alias(Some("u".to_string()))
                    .build(),
            )
            .add_dimension(
                "id",
                MockDimensionDefinition::builder()
                    .dimension_type("number".to_string())
                    .sql("id".to_string())
                    .build(),
            )
            .finish_cube()
            .build();

        let cube = schema.get_cube("users").unwrap();
        assert_eq!(cube.definition.static_data().name, "users");
        assert_eq!(
            cube.definition.static_data().sql_alias,
            Some("u".to_string())
        );
    }

    #[test]
    fn test_schema_lookups() {
        let schema = MockSchemaBuilder::new()
            .add_cube("users")
            .add_dimension(
                "visitor_id",
                MockDimensionDefinition::builder()
                    .dimension_type("number".to_string())
                    .sql("visitor_id".to_string())
                    .build(),
            )
            .add_dimension(
                "source",
                MockDimensionDefinition::builder()
                    .dimension_type("string".to_string())
                    .sql("source".to_string())
                    .build(),
            )
            .add_dimension(
                "created_at",
                MockDimensionDefinition::builder()
                    .dimension_type("time".to_string())
                    .sql("created_at".to_string())
                    .build(),
            )
            .finish_cube()
            .build();

        // Test dimension lookups
        let visitor_id = schema.get_dimension("users", "visitor_id").unwrap();
        assert_eq!(visitor_id.static_data().dimension_type, "number");

        let source = schema.get_dimension("users", "source").unwrap();
        assert_eq!(source.static_data().dimension_type, "string");

        let created_at = schema.get_dimension("users", "created_at").unwrap();
        assert_eq!(created_at.static_data().dimension_type, "time");

        // Test missing dimension
        assert!(schema.get_dimension("users", "nonexistent").is_none());
        assert!(schema.get_dimension("nonexistent_cube", "id").is_none());
    }

    #[test]
    fn test_complex_schema() {
        let schema = MockSchemaBuilder::new()
            .add_cube("users")
            .add_dimension(
                "id",
                MockDimensionDefinition::builder()
                    .dimension_type("number".to_string())
                    .sql("id".to_string())
                    .build(),
            )
            .add_dimension(
                "name",
                MockDimensionDefinition::builder()
                    .dimension_type("string".to_string())
                    .sql("name".to_string())
                    .build(),
            )
            .add_measure(
                "count",
                MockMeasureDefinition::builder()
                    .measure_type("count".to_string())
                    .sql("COUNT(*)".to_string())
                    .build(),
            )
            .finish_cube()
            .add_cube("orders")
            .add_dimension(
                "id",
                MockDimensionDefinition::builder()
                    .dimension_type("number".to_string())
                    .sql("id".to_string())
                    .build(),
            )
            .add_dimension(
                "user_id",
                MockDimensionDefinition::builder()
                    .dimension_type("number".to_string())
                    .sql("user_id".to_string())
                    .build(),
            )
            .add_measure(
                "count",
                MockMeasureDefinition::builder()
                    .measure_type("count".to_string())
                    .sql("COUNT(*)".to_string())
                    .build(),
            )
            .add_measure(
                "total_amount",
                MockMeasureDefinition::builder()
                    .measure_type("sum".to_string())
                    .sql("amount".to_string())
                    .build(),
            )
            .finish_cube()
            .add_cube("cards")
            .add_dimension(
                "id",
                MockDimensionDefinition::builder()
                    .dimension_type("number".to_string())
                    .sql("id".to_string())
                    .build(),
            )
            .add_measure(
                "count",
                MockMeasureDefinition::builder()
                    .measure_type("count".to_string())
                    .sql("COUNT(*)".to_string())
                    .build(),
            )
            .finish_cube()
            .build();

        // Verify all cubes exist
        assert_eq!(schema.cube_names().len(), 3);
        assert!(schema.get_cube("users").is_some());
        assert!(schema.get_cube("orders").is_some());
        assert!(schema.get_cube("cards").is_some());

        // Verify measures across cubes
        assert!(schema.get_measure("users", "count").is_some());
        assert!(schema.get_measure("orders", "count").is_some());
        assert!(schema.get_measure("orders", "total_amount").is_some());
        assert!(schema.get_measure("cards", "count").is_some());

        // Verify dimensions
        assert!(schema.get_dimension("users", "name").is_some());
        assert!(schema.get_dimension("orders", "user_id").is_some());
    }

    #[test]
    fn test_schema_with_segments() {
        use crate::test_fixtures::cube_bridge::MockSegmentDefinition;

        let schema = MockSchemaBuilder::new()
            .add_cube("users")
            .add_dimension(
                "id",
                MockDimensionDefinition::builder()
                    .dimension_type("number".to_string())
                    .sql("id".to_string())
                    .build(),
            )
            .add_measure(
                "count",
                MockMeasureDefinition::builder()
                    .measure_type("count".to_string())
                    .sql("COUNT(*)".to_string())
                    .build(),
            )
            .add_segment(
                "active",
                MockSegmentDefinition::builder()
                    .sql("{CUBE.status} = 'active'".to_string())
                    .build(),
            )
            .add_segment(
                "premium",
                MockSegmentDefinition::builder()
                    .sql("{CUBE.is_premium} = true".to_string())
                    .segment_type(Some("filter".to_string()))
                    .build(),
            )
            .finish_cube()
            .build();

        // Verify cube exists
        assert!(schema.get_cube("users").is_some());

        // Verify segments
        let active_segment = schema.get_segment("users", "active").unwrap();
        let sql = active_segment.sql().unwrap();
        assert_eq!(sql.args_names(), &vec!["CUBE"]);

        let premium_segment = schema.get_segment("users", "premium").unwrap();
        assert_eq!(
            premium_segment.static_data().segment_type,
            Some("filter".to_string())
        );

        // Verify missing segment
        assert!(schema.get_segment("users", "nonexistent").is_none());
        assert!(schema.get_segment("nonexistent_cube", "active").is_none());
    }

    #[test]
    fn test_complete_schema_with_all_members() {
        use crate::test_fixtures::cube_bridge::MockSegmentDefinition;

        let schema = MockSchemaBuilder::new()
            .add_cube("orders")
            .add_dimension(
                "id",
                MockDimensionDefinition::builder()
                    .dimension_type("number".to_string())
                    .sql("id".to_string())
                    .build(),
            )
            .add_dimension(
                "status",
                MockDimensionDefinition::builder()
                    .dimension_type("string".to_string())
                    .sql("status".to_string())
                    .build(),
            )
            .add_dimension(
                "created_at",
                MockDimensionDefinition::builder()
                    .dimension_type("time".to_string())
                    .sql("created_at".to_string())
                    .build(),
            )
            .add_measure(
                "count",
                MockMeasureDefinition::builder()
                    .measure_type("count".to_string())
                    .sql("COUNT(*)".to_string())
                    .build(),
            )
            .add_measure(
                "total_amount",
                MockMeasureDefinition::builder()
                    .measure_type("sum".to_string())
                    .sql("amount".to_string())
                    .build(),
            )
            .add_segment(
                "completed",
                MockSegmentDefinition::builder()
                    .sql("{CUBE.status} = 'completed'".to_string())
                    .build(),
            )
            .add_segment(
                "high_value",
                MockSegmentDefinition::builder()
                    .sql("{CUBE.amount} > 1000".to_string())
                    .build(),
            )
            .finish_cube()
            .build();

        let cube = schema.get_cube("orders").unwrap();

        // Verify all member types exist
        assert_eq!(cube.dimensions.len(), 3);
        assert_eq!(cube.measures.len(), 2);
        assert_eq!(cube.segments.len(), 2);

        // Verify lookups work for all member types
        assert!(schema.get_dimension("orders", "status").is_some());
        assert!(schema.get_measure("orders", "count").is_some());
        assert!(schema.get_segment("orders", "completed").is_some());
        assert!(schema.get_segment("orders", "high_value").is_some());
    }

    #[test]
    fn test_view_with_includes_all() {
        let schema = MockSchemaBuilder::new()
            .add_cube("users")
            .add_dimension(
                "id",
                MockDimensionDefinition::builder()
                    .dimension_type("number".to_string())
                    .sql("id".to_string())
                    .build(),
            )
            .add_dimension(
                "name",
                MockDimensionDefinition::builder()
                    .dimension_type("string".to_string())
                    .sql("name".to_string())
                    .build(),
            )
            .add_measure(
                "count",
                MockMeasureDefinition::builder()
                    .measure_type("count".to_string())
                    .sql("COUNT(*)".to_string())
                    .build(),
            )
            .finish_cube()
            .add_view("users_view")
            .include_cube("users", vec![]) // Include all members
            .finish_view()
            .build();

        // Verify view exists and is marked as view
        let view_cube = schema.get_cube("users_view").unwrap();
        assert_eq!(view_cube.definition.static_data().is_view, Some(true));

        // Verify all members were included
        assert_eq!(view_cube.dimensions.len(), 2);
        assert_eq!(view_cube.measures.len(), 1);

        // Verify member SQL references original cube
        let id_dim = schema.get_dimension("users_view", "id").unwrap();
        let id_sql = id_dim.sql().unwrap().unwrap();
        assert_eq!(id_sql.args_names(), &vec!["users"]);

        let count_measure = schema.get_measure("users_view", "count").unwrap();
        let count_sql = count_measure.sql().unwrap().unwrap();
        assert_eq!(count_sql.args_names(), &vec!["users"]);
    }

    #[test]
    fn test_view_with_specific_includes() {
        let schema = MockSchemaBuilder::new()
            .add_cube("users")
            .add_dimension(
                "id",
                MockDimensionDefinition::builder()
                    .dimension_type("number".to_string())
                    .sql("id".to_string())
                    .build(),
            )
            .add_dimension(
                "name",
                MockDimensionDefinition::builder()
                    .dimension_type("string".to_string())
                    .sql("name".to_string())
                    .build(),
            )
            .add_measure(
                "count",
                MockMeasureDefinition::builder()
                    .measure_type("count".to_string())
                    .sql("COUNT(*)".to_string())
                    .build(),
            )
            .finish_cube()
            .add_view("users_view")
            .include_cube("users", vec!["id".to_string(), "count".to_string()])
            .finish_view()
            .build();

        let view_cube = schema.get_cube("users_view").unwrap();

        // Only specified members should be included
        assert_eq!(view_cube.dimensions.len(), 1);
        assert_eq!(view_cube.measures.len(), 1);

        assert!(schema.get_dimension("users_view", "id").is_some());
        assert!(schema.get_dimension("users_view", "name").is_none());
        assert!(schema.get_measure("users_view", "count").is_some());
    }

    #[test]
    fn test_view_with_custom_members() {
        let schema = MockSchemaBuilder::new()
            .add_cube("users")
            .add_dimension(
                "id",
                MockDimensionDefinition::builder()
                    .dimension_type("number".to_string())
                    .sql("id".to_string())
                    .build(),
            )
            .add_measure(
                "count",
                MockMeasureDefinition::builder()
                    .measure_type("count".to_string())
                    .sql("COUNT(*)".to_string())
                    .build(),
            )
            .finish_cube()
            .add_view("users_view")
            .include_cube("users", vec!["id".to_string()])
            .add_dimension(
                "custom_dim",
                MockDimensionDefinition::builder()
                    .dimension_type("string".to_string())
                    .sql("CUSTOM_SQL".to_string())
                    .build(),
            )
            .add_measure(
                "custom_measure",
                MockMeasureDefinition::builder()
                    .measure_type("sum".to_string())
                    .sql("custom_value".to_string())
                    .build(),
            )
            .finish_view()
            .build();

        let view_cube = schema.get_cube("users_view").unwrap();

        // Should have both included and custom members
        assert_eq!(view_cube.dimensions.len(), 2); // id + custom_dim
        assert_eq!(view_cube.measures.len(), 1); // custom_measure

        assert!(schema.get_dimension("users_view", "id").is_some());
        assert!(schema.get_dimension("users_view", "custom_dim").is_some());
        assert!(schema.get_measure("users_view", "custom_measure").is_some());
    }

    #[test]
    fn test_view_with_join_path() {
        let schema = MockSchemaBuilder::new()
            .add_cube("orders")
            .add_dimension(
                "id",
                MockDimensionDefinition::builder()
                    .dimension_type("number".to_string())
                    .sql("id".to_string())
                    .build(),
            )
            .add_measure(
                "count",
                MockMeasureDefinition::builder()
                    .measure_type("count".to_string())
                    .sql("COUNT(*)".to_string())
                    .build(),
            )
            .finish_cube()
            .add_view("orders_view")
            .include_cube("users.orders", vec!["id".to_string(), "count".to_string()])
            .finish_view()
            .build();

        // Verify member SQL uses full join path
        let id_dim = schema.get_dimension("orders_view", "id").unwrap();
        let id_sql = id_dim.sql().unwrap().unwrap();
        assert_eq!(id_sql.args_names(), &vec!["users"]);

        let count_measure = schema.get_measure("orders_view", "count").unwrap();
        let count_sql = count_measure.sql().unwrap().unwrap();
        assert_eq!(count_sql.args_names(), &vec!["users"]);
    }

    #[test]
    fn test_view_with_multiple_long_join_paths() {
        let schema = MockSchemaBuilder::new()
            .add_cube("visitors")
            .add_dimension(
                "id",
                MockDimensionDefinition::builder()
                    .dimension_type("number".to_string())
                    .sql("id".to_string())
                    .build(),
            )
            .add_measure(
                "count",
                MockMeasureDefinition::builder()
                    .measure_type("count".to_string())
                    .sql("COUNT(*)".to_string())
                    .build(),
            )
            .finish_cube()
            .add_cube("visitor_checkins")
            .add_dimension(
                "checkin_id",
                MockDimensionDefinition::builder()
                    .dimension_type("number".to_string())
                    .sql("id".to_string())
                    .build(),
            )
            .add_measure(
                "checkin_count",
                MockMeasureDefinition::builder()
                    .measure_type("count".to_string())
                    .sql("COUNT(*)".to_string())
                    .build(),
            )
            .finish_cube()
            .add_view("multi_path_view")
            .include_cube(
                "visitors.visitor_checkins",
                vec!["checkin_id".to_string(), "checkin_count".to_string()],
            )
            .include_cube("visitors", vec!["id".to_string(), "count".to_string()])
            .finish_view()
            .build();

        let view_cube = schema.get_cube("multi_path_view").unwrap();

        // Verify all members from both cubes are included
        assert_eq!(view_cube.dimensions.len(), 2); // checkin_id + id
        assert_eq!(view_cube.measures.len(), 2); // checkin_count + count

        // Verify SQL for members from first include (with long join path)
        // SQL template should contain full path: {visitors.visitor_checkins.checkin_id}
        let checkin_id_dim = schema
            .get_dimension("multi_path_view", "checkin_id")
            .unwrap();
        let checkin_id_sql = checkin_id_dim.sql().unwrap().unwrap();

        // Compile template and check symbol_paths structure
        let (_template, args) = mock_compiled(checkin_id_sql);

        // Should have exactly one symbol path
        assert_eq!(
            args.symbol_paths.len(),
            1,
            "Should have exactly one symbol path"
        );

        // The symbol path should be ["visitors", "visitor_checkins", "checkin_id"]
        assert_eq!(
            args.symbol_paths[0],
            vec!["visitors", "visitor_checkins", "checkin_id"],
            "Symbol path should be visitors.visitor_checkins.checkin_id"
        );

        let checkin_count_measure = schema
            .get_measure("multi_path_view", "checkin_count")
            .unwrap();
        let checkin_count_sql = checkin_count_measure.sql().unwrap().unwrap();

        let (_template, args) = mock_compiled(checkin_count_sql);

        assert_eq!(
            args.symbol_paths.len(),
            1,
            "Should have exactly one symbol path"
        );
        assert_eq!(
            args.symbol_paths[0],
            vec!["visitors", "visitor_checkins", "checkin_count"],
            "Symbol path should be visitors.visitor_checkins.checkin_count"
        );

        // Verify SQL for members from second include (simple path)
        // SQL template should be: {visitors.id}
        let id_dim = schema.get_dimension("multi_path_view", "id").unwrap();
        let id_sql = id_dim.sql().unwrap().unwrap();

        let (_template, args) = mock_compiled(id_sql);

        assert_eq!(
            args.symbol_paths.len(),
            1,
            "Should have exactly one symbol path"
        );
        assert_eq!(
            args.symbol_paths[0],
            vec!["visitors", "id"],
            "Symbol path should be visitors.id"
        );

        let count_measure = schema.get_measure("multi_path_view", "count").unwrap();
        let count_sql = count_measure.sql().unwrap().unwrap();

        let (_template, args) = mock_compiled(count_sql);

        assert_eq!(
            args.symbol_paths.len(),
            1,
            "Should have exactly one symbol path"
        );
        assert_eq!(
            args.symbol_paths[0],
            vec!["visitors", "count"],
            "Symbol path should be visitors.count"
        );
    }

    #[test]
    #[should_panic(expected = "Duplicate member 'id' in view 'multi_view'")]
    fn test_view_duplicate_members_panic() {
        MockSchemaBuilder::new()
            .add_cube("users")
            .add_dimension(
                "id",
                MockDimensionDefinition::builder()
                    .dimension_type("number".to_string())
                    .sql("id".to_string())
                    .build(),
            )
            .finish_cube()
            .add_cube("orders")
            .add_dimension(
                "id",
                MockDimensionDefinition::builder()
                    .dimension_type("number".to_string())
                    .sql("id".to_string())
                    .build(),
            )
            .finish_cube()
            .add_view("multi_view")
            .include_cube("users", vec![])
            .include_cube("orders", vec![])
            .finish_view()
            .build();
    }

    use indoc::indoc;

    #[test]
    fn test_from_yaml() {
        let yaml = indoc! {r#"
            cubes:
              - name: orders
                sql: "SELECT * FROM orders"
                dimensions:
                  - name: id
                    type: number
                    sql: id
                    primary_key: true
                  - name: status
                    type: string
                    sql: status
                measures:
                  - name: count
                    type: count
                    owned_by_cube: true
        "#};

        let schema = MockSchema::from_yaml(yaml).unwrap();

        assert!(schema.get_cube("orders").is_some());

        let id_dim = schema.get_dimension("orders", "id").unwrap();
        assert_eq!(id_dim.static_data().dimension_type, "number");
        assert_eq!(id_dim.static_data().primary_key, Some(true));

        let count_measure = schema.get_measure("orders", "count").unwrap();
        assert_eq!(count_measure.static_data().measure_type, "count");
    }

    #[test]
    #[should_panic(expected = "Failed to read YAML fixture")]
    fn test_from_yaml_file_not_found() {
        MockSchema::from_yaml_file("nonexistent.yaml");
    }

    #[test]
    fn test_schema_with_granularities() {
        use crate::test_fixtures::cube_bridge::MockGranularityDefinition;

        let schema = MockSchemaBuilder::new()
            .add_cube("orders")
            .add_dimension(
                "id",
                MockDimensionDefinition::builder()
                    .dimension_type("number".to_string())
                    .sql("id".to_string())
                    .primary_key(Some(true))
                    .build(),
            )
            .add_dimension(
                "created_at",
                MockDimensionDefinition::builder()
                    .dimension_type("time".to_string())
                    .sql("created_at".to_string())
                    .build(),
            )
            .add_granularity(
                "created_at",
                "half_year",
                MockGranularityDefinition::builder()
                    .interval("6 months")
                    .origin("2024-01-01")
                    .build(),
            )
            .add_granularity(
                "created_at",
                "fiscal_year",
                MockGranularityDefinition::builder()
                    .interval("1 year")
                    .offset("1 month")
                    .build(),
            )
            .finish_cube()
            .build();

        // Verify granularity accessor
        let half_year = schema
            .get_granularity("orders", "created_at", "half_year")
            .expect("half_year should exist");
        assert_eq!(half_year.static_data().interval, "6 months");
        assert_eq!(
            half_year.static_data().origin,
            Some("2024-01-01".to_string())
        );

        let fiscal_year = schema
            .get_granularity("orders", "created_at", "fiscal_year")
            .expect("fiscal_year should exist");
        assert_eq!(fiscal_year.static_data().interval, "1 year");
        assert_eq!(
            fiscal_year.static_data().offset,
            Some("1 month".to_string())
        );

        // Missing granularity returns None
        assert!(schema
            .get_granularity("orders", "created_at", "nonexistent")
            .is_none());
        assert!(schema
            .get_granularity("orders", "id", "half_year")
            .is_none());
        assert!(schema
            .get_granularity("nonexistent", "created_at", "half_year")
            .is_none());
    }
}

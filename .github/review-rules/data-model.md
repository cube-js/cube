# Review rules: data model and planning

Read when the diff touches the schema compiler, the model schema, the native
extension or the Tesseract planner.

## correctness

### A model property works in only one of the two languages

Flag a new or changed model property handled in YAML but not JavaScript, or the reverse. YAML takes snake_case lists and JavaScript camelCase keyed objects, so check the transpilers, the `YamlCompiler` and normalization at the nesting level it lives on.

### A validator accepts what the compiler ignores

Flag `CubeValidator` accepting a property, value or combination that the evaluator or planner never reads. The model compiles and the setting silently does nothing. Reject it, or implement it.

### A property is added to one planner's contract only

Flag a model property or query option that Tesseract reads but the bridge doesn't pass, or that only the legacy planner honors, unless the PR says it is unsupported there and it fails with an error rather than being ignored.

### Shared SQL generation spells a literal one dialect lacks

Flag `TRUE`, `FALSE`, `||` or `::type` hard-coded in `BaseQuery`, `CubeEvaluator` or the planner: SQL Server has no `TRUE`, MySQL reads `||` as OR. Ask for the dialect's template or method. Not this: a default in `sqlTemplates()` or in a method dialects override.

### A name heuristic matches parts of words

Flag scaffolding or type inference that looks for a short keyword (`id`, `key`, `time`, `is`) with a substring match on a column name: `paid`, `lifetime`. Split the name into words and compare whole words.

## quality

### Joi accepting a field is taken as public model input

Don't ask for docs or editor support for a field that Joi accepts only for internal, compiler-set or legacy use. In `CubeValidator` such a key takes `.meta({ hidden: true })` or `.meta({ setByCompiler: true })`; flag one that lacks it.

## testing

### A `CubeValidator` change leaves the model schema behind

Flag a changed `CubeValidator` schema without the matching `packages/cubejs-model-schema` snapshot update, or a snapshot update that drops or narrows a key the PR doesn't mention. The snapshot is the reviewed copy of the manifest.

### A new model property has no fixture that compiles

Flag a new property tested only against the Joi schema. Ask for a model that uses it, compiled and checked in the generated SQL or meta, in YAML and in JavaScript.

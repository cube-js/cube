/**
 * Whether a file of an export bucket only tracks the export and has no rows. Databricks and Spark
 * write such files next to the data: `_SUCCESS`, `_started_<id>` and `_committed_<id>`. The last
 * two are JSON, which Cube Store would import as rows.
 */
export function isMarkerFile(name: string): boolean {
  return name.slice(name.lastIndexOf('/') + 1).startsWith('_');
}

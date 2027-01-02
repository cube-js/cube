export type Cast = {
  DATE_PREFIX: string,
  DATE_SUFFIX: string,
  SELECT_PREFIX: string,
  SELECT_SUFFIX: string,
  CREATE_TBL_PREFIX: string,
  CREATE_TBL_SUFFIX: string,
  CREATE_SUB_PREFIX: string,
  CREATE_SUB_SUFFIX: string,
  USE_SCHEMA: string,
  GENERATE_BIG_SERIES?: string,
  TRUE_LITERAL?: string,
  FALSE_LITERAL?: string,
  /**
   * Creates the retail calendar from its first row and inserts the other ones. Redshift needs about
   * 30 seconds for a query with a UNION ALL branch per row.
   */
  INSERT_ROWS?: boolean,
};

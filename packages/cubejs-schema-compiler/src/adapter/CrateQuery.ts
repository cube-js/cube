import { PostgresQuery } from './PostgresQuery';
import { UserError } from '../compiler/UserError';

export class CrateQuery extends PostgresQuery {
  public hllInit(_sql: string): string {
    throw new UserError('Not implemented yet');
  }

  public hllMerge(_sql: string): string {
    throw new UserError('Not implemented yet');
  }

  public countDistinctApprox(sql: string): string {
    return `hyperloglog_distinct(${sql})`;
  }

  public sqlTemplates() {
    const templates = super.sqlTemplates();
    delete templates.functions.WIDTH_BUCKET;
    // CrateDB has no covariance aggregates
    delete templates.functions.COVAR_POP;
    delete templates.functions.COVAR_SAMP;
    // CrateDB has no LOG10; LOG with one argument is the base 10 logarithm
    templates.functions.DLOG10 = 'LOG({{ args_concat }})';
    templates.functions.APPROXDISTINCT = 'HYPERLOGLOG_DISTINCT({{ args_concat }})';
    return templates;
  }
}

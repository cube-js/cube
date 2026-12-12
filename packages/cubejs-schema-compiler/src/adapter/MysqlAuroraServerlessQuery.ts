import { MysqlQuery } from './MysqlQuery';
import { ParamAllocator } from './ParamAllocator';

class MysqlAuroraServerlessParamAllocator extends ParamAllocator {
  public paramPlaceHolder(paramIndex: number) {
    return `:b${paramIndex}`;
  }
}

/**
 * The RDS Data API binds named parameters only. Emitting them here keeps the driver
 * from rewriting `?` in finished SQL, where it cannot tell a placeholder from text.
 */
export class MysqlAuroraServerlessQuery extends MysqlQuery {
  public newParamAllocator(expressionParams?: unknown[]) {
    return new MysqlAuroraServerlessParamAllocator(expressionParams);
  }

  public sqlTemplates() {
    const templates = super.sqlTemplates();
    templates.params.param = ':b{{ param_index }}';
    return templates;
  }
}

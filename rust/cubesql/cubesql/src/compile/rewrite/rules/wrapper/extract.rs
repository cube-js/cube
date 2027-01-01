use crate::{
    compile::rewrite::{
        analysis::OriginalExpr,
        literal_expr,
        rewriter::{CubeEGraph, CubeRewrite},
        rules::wrapper::WrapperRules,
        transforming_rewrite, wrapper_pullup_replacer, wrapper_replacer_context,
        LiteralExprValue,
    },
    var, var_iter,
};
use datafusion::{
    arrow::datatypes::DataType,
    logical_plan::{Expr, Operator},
};
use egg::Subst;

impl WrapperRules {
    pub fn extract_rules(&self, rules: &mut Vec<CubeRewrite>) {
        rules.extend(vec![transforming_rewrite(
            "wrapper-pull-up-extract",
            self.fun_expr(
                "DatePart",
                vec![
                    wrapper_pullup_replacer(
                        literal_expr("?date_part"),
                        wrapper_replacer_context(
                            "?alias_to_cube",
                            "?push_to_cube",
                            "?in_projection",
                            "?cube_members",
                            "?grouped_subqueries",
                            "?ungrouped_scan",
                            "?input_data_source",
                        ),
                    ),
                    wrapper_pullup_replacer(
                        "?date",
                        wrapper_replacer_context(
                            "?alias_to_cube",
                            "?push_to_cube",
                            "?in_projection",
                            "?cube_members",
                            "?grouped_subqueries",
                            "?ungrouped_scan",
                            "?input_data_source",
                        ),
                    ),
                ],
            ),
            wrapper_pullup_replacer(
                self.fun_expr(
                    "DatePart",
                    vec![literal_expr("?date_part"), "?date".to_string()],
                ),
                wrapper_replacer_context(
                    "?alias_to_cube",
                    "?push_to_cube",
                    "?in_projection",
                    "?cube_members",
                    "?grouped_subqueries",
                    "?ungrouped_scan",
                    "?input_data_source",
                ),
            ),
            self.transform_date_part_expr("?date_part", "?date", "?input_data_source"),
        )]);
    }

    fn transform_date_part_expr(
        &self,
        date_part_var: &'static str,
        date_var: &'static str,
        input_data_source_var: &'static str,
    ) -> impl Fn(&mut CubeEGraph, &mut Subst) -> bool {
        let date_part_var = var!(date_part_var);
        let date_var = var!(date_var);
        let input_data_source_var = var!(input_data_source_var);
        let meta = self.meta_context.clone();
        move |egraph, subst| {
            let Ok(data_source) = Self::get_data_source(egraph, subst, input_data_source_var)
            else {
                return false;
            };

            let has_template = |name| Self::can_rewrite_template(&data_source, &meta, name);
            if !has_template("expressions/extract") {
                return false;
            }

            // An unrestricted context has no dialect to opt out of anything
            if data_source.specific().is_none()
                || !has_template("expressions/extract_no_interval_operand")
            {
                return true;
            }

            // A `+` or `-` directly under a date part is timestamp arithmetic
            let Some(OriginalExpr::Expr(mut date)) =
                egraph[subst[date_var]].data.original_expr.clone()
            else {
                return true;
            };
            while let Expr::Cast { expr, .. } | Expr::TryCast { expr, .. } = date {
                date = *expr;
            }

            let Expr::BinaryExpr {
                left,
                op: op @ (Operator::Plus | Operator::Minus),
                right,
                ..
            } = date
            else {
                return true;
            };

            // `extract_epoch_diff` renders a difference of timestamps, not minus an interval
            op == Operator::Minus
                && has_template("expressions/extract_epoch_diff")
                // An interval, or arithmetic that may hold one, isn't a timestamp operand
                && ![left, right].iter().any(|side| match &**side {
                    Expr::Literal(value) => matches!(value.get_datatype(), DataType::Interval(_)),
                    side => matches!(side, Expr::BinaryExpr { .. }),
                })
                && var_iter!(egraph[subst[date_part_var]], LiteralExprValue)
                    .any(|part| part.to_string().eq_ignore_ascii_case("epoch"))
        }
    }
}

use polars::prelude::*;

/// Generate FID and IID columns by copying the column at `iid_index`, returning
/// a frame whose columns are FID, IID, followed by all remaining original
/// columns.
///
/// The returned plan transforms the input in a single scan when collected.
pub fn standardize(mut lf: LazyFrame, iid_index: i64) -> PolarsResult<LazyFrame> {
    let schema = lf.collect_schema()?;

    // The generated columns are named FID/IID. Bail out if any other input
    // column already uses those names, otherwise the result would contain
    // duplicate column names.
    let conflicts: Vec<String> = schema
        .iter_names()
        .enumerate()
        .filter(|(i, name)| (*i as i64) != iid_index && matches!(name.as_str(), "FID" | "IID"))
        .map(|(_, name)| name.to_string())
        .collect();

    if !conflicts.is_empty() {
        return Err(PolarsError::Duplicate(
            format!(
                "input file already contains column(s) named {}; \
                 generating FID/IID would create duplicate column names",
                conflicts.join(", ")
            )
            .into(),
        ));
    }

    // A single select keeps the whole transformation in one scan of the input.
    let mut exprs: Vec<Expr> = Vec::with_capacity(schema.len() + 1);
    exprs.push(nth(iid_index).as_expr().alias("FID"));
    exprs.push(nth(iid_index).as_expr().alias("IID"));
    for (i, name) in schema.iter_names().enumerate() {
        if (i as i64) != iid_index {
            exprs.push(col(name.clone()));
        }
    }

    Ok(lf.select(exprs))
}

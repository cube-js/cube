use cubenativeutils::CubeError;

/// A row-level filter of an access policy. `V` is what stands for its values:
/// the callback that computes them in the model, the computed values in a query.
#[derive(Clone, Debug, PartialEq)]
pub enum PolicyFilter<V> {
    Member {
        member: String,
        operator: String,
        values: V,
    },
    And(Vec<PolicyFilter<V>>),
    Or(Vec<PolicyFilter<V>>),
}

impl<V> PolicyFilter<V> {
    pub fn try_map_values<W>(
        &self,
        f: &mut impl FnMut(&V) -> Result<W, CubeError>,
    ) -> Result<PolicyFilter<W>, CubeError> {
        Ok(match self {
            Self::Member {
                member,
                operator,
                values,
            } => PolicyFilter::Member {
                member: member.clone(),
                operator: operator.clone(),
                values: f(values)?,
            },
            Self::And(items) => PolicyFilter::And(Self::try_map_all(items, f)?),
            Self::Or(items) => PolicyFilter::Or(Self::try_map_all(items, f)?),
        })
    }

    fn try_map_all<W>(
        items: &[Self],
        f: &mut impl FnMut(&V) -> Result<W, CubeError>,
    ) -> Result<Vec<PolicyFilter<W>>, CubeError> {
        items.iter().map(|item| item.try_map_values(f)).collect()
    }
}

/// The rows an access policy grants.
#[derive(Clone, Debug, PartialEq)]
pub enum RowLevel<V> {
    All,
    /// Rows every filter keeps.
    Filtered(Vec<PolicyFilter<V>>),
}

impl<V> RowLevel<V> {
    pub fn try_map_values<W>(
        &self,
        f: &mut impl FnMut(&V) -> Result<W, CubeError>,
    ) -> Result<RowLevel<W>, CubeError> {
        Ok(match self {
            Self::All => RowLevel::All,
            Self::Filtered(filters) => RowLevel::Filtered(
                filters
                    .iter()
                    .map(|filter| filter.try_map_values(f))
                    .collect::<Result<_, _>>()?,
            ),
        })
    }
}

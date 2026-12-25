//! Arithmetic between two `DECIMAL` operands of any digits.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The kernels `+`, `-`, `*`, `/` and `%` run on two decimal operands, each a column or
//!   a scalar of either width: the integer a batch calculates in, the width its result is stored
//!   in, the lanes that failed, and why a failed lane failed.
//! - **Depends on.** `nervix-decimal`, which alone decides the digits of a result and calculates its
//!   value, the checked lanes and the operators of the numeric kernels, and Arrow's decimal arrays.
//! - **Must not know.** Registers, programs, spans, or how a failed lane is recorded as a row
//!   error.
//!
//! Arrow's own kernels give a result the same digits, but one overflow or one zero divisor fails
//! their whole batch, and a result of one digit more than 38 passes them unseen. Here every result
//! is checked against its digits, and a lane fails alone.
//!
//! Two operands of up to 38 digits calculate in 128 bits, and an operand of more in 256. What an
//! operation prepares from the digits of its operands, it prepares once per batch.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use arrow_array::{
    ArrowPrimitiveType, PrimitiveArray,
    types::{Decimal128Type, Decimal256Type, DecimalType as ArrowDecimal},
};
use nervix_decimal::{
    Addition, Division, Multiplication, ProductRefusal, Remainder, Unscaled as UnscaledInteger,
};
use nervix_models::{DecimalDigits, DecimalType, DecimalWidth, i256};

use super::DecimalOperand;
use crate::{
    batch::TypedArray,
    error::{DecimalOperation, DivisionOperation, SideErrorReason},
    numeric::{Arithmetic, Checked, FailedLanes},
    operand::Operand,
};

/// A decimal column a checked kernel computed, in the digits of its result, and the lanes whose
/// operation failed.
pub(crate) struct CheckedDecimal {
    pub(crate) column: TypedArray,
    pub(crate) failed: FailedLanes,
}

impl CheckedDecimal {
    /// The lanes `checked` computed, declared with `digits`, which `T` stores.
    fn new<T: ArrowDecimal>(checked: Checked<T>, digits: DecimalDigits) -> Self
    where
        TypedArray: From<PrimitiveArray<T>>,
    {
        let data_type = DecimalType::from(digits).arrow_data_type();
        Self {
            column: checked.column.with_data_type(data_type).into(),
            failed: checked.failed,
        }
    }
}

/// A stored unscaled value, read as the integer a calculation is done in.
trait ReadAs<N> {
    fn read(self) -> N;
}

impl ReadAs<i128> for i128 {
    fn read(self) -> i128 {
        self
    }
}

impl ReadAs<i256> for i128 {
    fn read(self) -> i256 {
        i256::from_i128(self)
    }
}

impl ReadAs<i256> for i256 {
    fn read(self) -> i256 {
        self
    }
}

impl Arithmetic {
    /// The digits of this operator's result over operands of `left` and `right`, or why no decimal
    /// holds it.
    pub(crate) fn decimal_digits(
        self,
        left: DecimalDigits,
        right: DecimalDigits,
    ) -> Result<DecimalDigits, ProductRefusal> {
        match self {
            Self::Add | Self::Sub => Ok(DecimalDigits::of_sum(left, right)),
            Self::Mul => DecimalDigits::of_product(left, right),
            Self::Div => Ok(DecimalDigits::of_quotient(left, right)),
            Self::Rem => Ok(DecimalDigits::of_remainder(left, right)),
        }
    }

    /// Applies this operator to two decimal operands of one batch. Every lane whose result has more
    /// digits than the result is declared with fails, as does every quotient or remainder by zero.
    /// The two operands are refused together where no decimal holds their product.
    pub(crate) fn evaluate_decimals(
        self,
        left: DecimalOperand<'_>,
        right: DecimalOperand<'_>,
    ) -> Result<CheckedDecimal, ProductRefusal> {
        let digits = self.decimal_digits(left.digits(), right.digits())?;
        let wide = match (left, right) {
            (DecimalOperand::Narrow(left), DecimalOperand::Narrow(right)) => {
                let checked = self.calculate::<_, _, Decimal128Type>(left, right)?;
                return Ok(CheckedDecimal::new(checked, digits));
            }
            (DecimalOperand::Narrow(left), DecimalOperand::Wide(right)) => {
                self.calculate::<_, _, Decimal256Type>(left, right)?
            }
            (DecimalOperand::Wide(left), DecimalOperand::Narrow(right)) => {
                self.calculate::<_, _, Decimal256Type>(left, right)?
            }
            (DecimalOperand::Wide(left), DecimalOperand::Wide(right)) => {
                self.calculate::<_, _, Decimal256Type>(left, right)?
            }
        };
        Ok(match digits.width() {
            DecimalWidth::Bits256 => CheckedDecimal::new(wide, digits),
            // A quotient or a remainder may need no more than 38 digits though an operand has more.
            DecimalWidth::Bits128 => {
                let Checked { column, failed } = wide;
                let narrow = Checked::<Decimal128Type>::of_values(&column, i256::to_i128);
                CheckedDecimal::new(
                    Checked {
                        column: narrow.column,
                        failed,
                    },
                    digits,
                )
            }
        })
    }

    /// Calculates every lane in the integer `T` stores, which holds both operands and the result.
    fn calculate<L, R, T>(
        self,
        left: Operand<'_, PrimitiveArray<L>>,
        right: Operand<'_, PrimitiveArray<R>>,
    ) -> Result<Checked<T>, ProductRefusal>
    where
        L: ArrowDecimal,
        R: ArrowDecimal,
        T: ArrowPrimitiveType,
        L::Native: ReadAs<T::Native>,
        R::Native: ReadAs<T::Native>,
        T::Native: UnscaledInteger,
    {
        let left_digits = super::column_digits(left.array());
        let right_digits = super::column_digits(right.array());
        // Each arm hands over its own lane function, so each compiles to a loop of its own.
        Ok(match self {
            Self::Add => {
                let addition = Addition::new(left_digits, right_digits);
                Checked::of_pairs(left, right, |left, right| {
                    addition.sum(left.read(), right.read())
                })
            }
            Self::Sub => {
                let addition = Addition::new(left_digits, right_digits);
                Checked::of_pairs(left, right, |left, right| {
                    addition.difference(left.read(), right.read())
                })
            }
            Self::Mul => {
                let multiplication = Multiplication::new(left_digits, right_digits)?;
                Checked::of_pairs(left, right, |left, right| {
                    multiplication.product(left.read(), right.read())
                })
            }
            Self::Div => {
                let division = Division::new(left_digits, right_digits);
                Checked::of_pairs(left, right, |left, right| {
                    division.quotient(left.read(), right.read())
                })
            }
            Self::Rem => {
                let remainder = Remainder::new(left_digits, right_digits);
                Checked::of_pairs(left, right, |left, right| {
                    remainder.remainder(left.read(), right.read())
                })
            }
        })
    }

    /// Why a decimal lane of this operator failed, given whether the lane's right operand is zero.
    /// A remainder has no more digits than its divisor, so only a zero divisor fails one.
    pub(crate) const fn decimal_failure(self, right_is_zero: bool) -> SideErrorReason {
        match self {
            Self::Add => SideErrorReason::DecimalOverflow(DecimalOperation::Addition),
            Self::Sub => SideErrorReason::DecimalOverflow(DecimalOperation::Subtraction),
            Self::Mul => SideErrorReason::DecimalOverflow(DecimalOperation::Multiplication),
            Self::Div => {
                if right_is_zero {
                    SideErrorReason::DecimalDivisionByZero(DivisionOperation::Division)
                } else {
                    SideErrorReason::DecimalOverflow(DecimalOperation::Division)
                }
            }
            Self::Rem => SideErrorReason::DecimalDivisionByZero(DivisionOperation::Remainder),
        }
    }
}

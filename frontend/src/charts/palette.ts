/**
 * Categorical slots in fixed order, for the one chart with several
 * nominal series (the operator's per-customer stack). Assigned in order,
 * never cycled: past six, the rest fold into "Other".
 */
export const CATEGORICAL = {
  light: ['#2a78d6', '#eb6834', '#1baf7a', '#eda100', '#e87ba4', '#008300'],
  dark: ['#3987e5', '#d95926', '#199e70', '#c98500', '#d55181', '#008300'],
};

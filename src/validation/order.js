/**
 * Order validation.
 *
 * validateOrder() checks one CSV row and returns either the cleaned-up order or a list of errors.
 * The rules match the CHECK constraints in db/schema.sql, so a row that passes here
 * will never be rejected by the database.
 */

export const ORDER_STATUSES = ['pending', 'processing', 'shipped', 'delivered', 'cancelled', 'refunded'];
export const REQUIRED_COLUMNS = ['order_id', 'customer_id', 'order_date', 'order_amount', 'status'];

const MAX_CUSTOMER_ID_LENGTH = 64;

// The spec spells the column "order_amout"; accept both spellings.
const COLUMN_ALIASES = { order_amout: 'order_amount' };

const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

// Up to 12 digits, optionally followed by 1–2 decimals. Fits numeric(14,2).
const AMOUNT_PATTERN = /^\d{1,12}(\.\d{1,2})?$/;

// Examples that match: 2024-03-14 | 2024-03-14T09:26 | 2024-03-14 09:26:53 | 2024-03-14T09:26:53.123Z | 2024-03-14T09:26:53+05:30
const DATE_PATTERN = /^\d{4}-\d{2}-\d{2}([T ]\d{2}:\d{2}(:\d{2}(\.\d{1,6})?)?(Z|[+-]\d{2}:?\d{2})?)?$/;
const TIMEZONE_SUFFIX = /(Z|[+-]\d{2}:?\d{2})$/;

// ---------------------------------------------------------------------------------------------
// Header helpers
// ---------------------------------------------------------------------------------------------

/** Trims and lower-cases header names, and applies aliases. */
export function normalizeHeader(headers) {
  return headers.map((header) => {
    const name = String(header).trim().toLowerCase();
    return COLUMN_ALIASES[name] ?? name;
  });
}

/** Returns the required columns that are missing from the header. */
export function findMissingColumns(headers) {
  return REQUIRED_COLUMNS.filter((column) => !headers.includes(column));
}

// ---------------------------------------------------------------------------------------------
// Row validation
// ---------------------------------------------------------------------------------------------

/**
 * @returns {{ ok: true, order: object } | { ok: false, errors: string[] }}
 */
export function validateOrder(row) {
  const orderId = clean(row.order_id).toLowerCase();
  const customerId = clean(row.customer_id);
  const orderDate = parseOrderDate(clean(row.order_date));
  const orderAmount = clean(row.order_amount);
  const status = clean(row.status).toLowerCase();

  const errors = [];

  if (!UUID_PATTERN.test(orderId)) {
    errors.push('order_id must be a UUID');
  }
  if (customerId === '') {
    errors.push('customer_id is required');
  } else if (customerId.length > MAX_CUSTOMER_ID_LENGTH) {
    errors.push(`customer_id must be at most ${MAX_CUSTOMER_ID_LENGTH} characters`);
  }
  if (orderDate === null) {
    errors.push('order_date must be an ISO-8601 date/timestamp');
  }
  if (!AMOUNT_PATTERN.test(orderAmount)) {
    errors.push('order_amount must be a non-negative decimal with at most 2 decimal places');
  }
  if (!ORDER_STATUSES.includes(status)) {
    errors.push(`status must be one of: ${ORDER_STATUSES.join(', ')}`);
  }

  if (errors.length > 0) {
    return { ok: false, errors };
  }

  return {
    ok: true,
    order: {
      orderId,
      customerId,
      orderDate: orderDate.toISOString(),
      orderAmount, // kept as a string so money never becomes a float
      status,
    },
  };
}

function clean(value) {
  return (value ?? '').trim();
}

/**
 * Turns an ISO-8601 string into a Date, or returns null if it is invalid.
 * A timestamp without a timezone is treated as UTC
 * (JavaScript would otherwise use the server's local timezone).
 */
function parseOrderDate(text) {
  if (!DATE_PATTERN.test(text) || !isRealCalendarDate(text.slice(0, 10))) {
    return null;
  }

  let isoText = text.replace(' ', 'T');
  const hasTime = isoText.includes('T');
  if (hasTime && !TIMEZONE_SUFFIX.test(isoText)) {
    isoText += 'Z';
  }

  const date = new Date(isoText);
  return Number.isNaN(date.getTime()) ? null : date;
}

/** Rejects dates like 2024-02-30, which JavaScript would silently turn into 2024-03-01. */
function isRealCalendarDate(yyyyMmDd) {
  const [year, month, day] = yyyyMmDd.split('-').map(Number);
  const date = new Date(Date.UTC(year, month - 1, day));
  return date.getUTCFullYear() === year && date.getUTCMonth() === month - 1 && date.getUTCDate() === day;
}

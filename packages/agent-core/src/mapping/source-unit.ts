/**
 * Detect the UNIT a source column's values are expressed in — currency first.
 *
 * ⚠ WHY THIS IS ITS OWN MODULE. The detection was written inside a backfill script, which fixed
 * the columns that already existed and did NOTHING for the next connection: a brand-new
 * `invoice_gbp` mapped to the right CONCEPT and silently lost "GBP", exactly the gap the backfill
 * was created to close. A fix that only works on historical data is not a fix, it is a cleanup.
 *
 * One detector, two consumers — the live mapping path (`saveMappingResults`) and the backfill —
 * so the pipeline and the repair can never disagree about what `svc_cost_gbp` means.
 *
 * ⚠ THIS IS NOT COMPOUND EXTRACTION AND MUST NOT BECOME IT. A compound column carries ≥2 semantic
 * units PER CELL ("Sigma-Aldrich 99% NaCl"); a `freight_eur` cell holds `1250.00` — ONE unit. The
 * currency lives in the HEADER, and compound extraction only ever sees cell values, so it would
 * find nothing to split. The unit is metadata ABOUT the column, which is why it belongs on the
 * mapping rather than in the data.
 *
 * Encoding — the PREFIX carries how much is actually known:
 *   `per-row:<concept>`  a field on the same table records the unit of each record (a currency for money, a unit field
 *                        of the measure's own kind of record otherwise: `meter_reading.unit` beside `meter_reading.value`)
 *   `GBP` / `EUR` / …    an ISO token in the column NAME; a fixed, whole-column fact
 *   `kg` / `%` / …       any other measure's unit the AI read in the name or the values carry
 *   `assumed:USD`        money, defaulted, stated nowhere by the source
 *   null                 not stated (or not a measure)
 * Money may carry a scale or period the column name states after its currency, in brackets (2026-11-21):
 * `USD (thousands)`, `assumed:USD (per month)`, `per-row:currency.code (thousands)`. Figures in different recorded
 * units, scales or periods are never added (apps/web/lib/mcp/measure-units.ts).
 */

/** ISO 4217 codes worth detecting in a column name. An external invariant — correctly hardcoded. */
const CURRENCY_TOKENS = new Set([
  'usd', 'eur', 'gbp', 'jpy', 'chf', 'cad', 'aud', 'nzd', 'sek', 'nok', 'dkk',
  'cny', 'rmb', 'hkd', 'sgd', 'inr', 'brl', 'mxn', 'zar', 'krw', 'pln', 'ils',
]);

/** Currency defaulted when a monetary column states none. A product decision, not a detection. */
export const DEFAULT_CURRENCY = 'USD';
export const ASSUMED_PREFIX = 'assumed:';
export const PER_ROW_PREFIX = 'per-row:';

/**
 * Entities whose measures are money. ENTITY decides, because a FIELD token cannot: `amount` means
 * money on `order.amount` and a physical VOLUME on `sample.amount`. Testing tokens across the whole
 * name produced errors in both directions on the real namespace — `sample.amount` stamped as USD
 * (a wrong claim about data) and `subscription.mrr` missed.
 */
const MONEY_ENTITIES = new Set([
  'cost', 'expense', 'invoice', 'payment', 'revenue', 'budget', 'order', 'order_line_item',
  'opportunity', 'pricebook_entry', 'subscription', 'transaction', 'charge', 'refund',
]);
/** Field tokens that mean money on ANY entity — unambiguous across the namespace. */
const MONEY_FIELDS = ['price', 'cost', 'revenue', 'mrr', 'arr', 'salary', 'fee', 'freight', 'budget', 'subtotal'];
/** Field tokens that veto money even on a monetary entity — `order.quantity` is not currency. */
const NOT_MONEY_FIELDS = [
  'count', 'quantity', 'qty', 'rate', 'percent', 'pct', 'factor', 'size', 'point', 'level',
  'score', 'ratio', 'days', 'hours', 'minutes', 'weight', 'probability', 'progress', 'limit',
  'concentration', 'mean', 'dev', 'override',
];

/** Split a column name into lowercase word tokens, whatever casing convention the source uses. */
export function unitTokens(col: string): string[] {
  return col
    .replace(/([a-z0-9])([A-Z])/g, '$1 $2')
    .split(/[^A-Za-z0-9]+/)
    .filter(Boolean)
    .map((t) => t.toLowerCase());
}

/** ISO currency named in the column itself, e.g. `svc_cost_gbp` → "GBP". */
export function currencyFromColumnName(col: string): string | null {
  for (const t of unitTokens(col || '')) if (CURRENCY_TOKENS.has(t)) return t.toUpperCase();
  return null;
}

/** Is this concept a MONETARY measure? Fails closed — an unknown shape is not money. */
export function isMonetaryConcept(canonicalName: string, semanticType?: string | null): boolean {
  if (semanticType && semanticType.toLowerCase() !== 'measure') return false;
  const [entity = '', field = ''] = (canonicalName || '').toLowerCase().split('.');
  const fields = field.replace(/[^a-z0-9]+/g, ' ').split(' ').filter(Boolean);
  if (fields.some((t) => NOT_MONEY_FIELDS.includes(t))) return false;
  if (fields.some((t) => MONEY_FIELDS.includes(t))) return true;
  return MONEY_ENTITIES.has(entity);
}

export interface DetectUnitInput {
  sourceColumn: string;
  conceptCanonicalName: string;
  semanticType?: string | null;
  /**
   * Canonical name of a currency concept mapped on the SAME source table, if any
   * (e.g. "currency.code"). The source stating it as data beats a header convention, and it can
   * legitimately differ per row — which is why it is recorded as `per-row:` rather than resolved
   * to a single code here.
   */
  siblingCurrencyConcept?: string | null;
  /**
   * Every concept mapped on the SAME source table (2026-11-21). A unit field of the measure's own kind of record among
   * them records the unit per record, for any measure (`perRecordUnitField`); a currency field does for money.
   */
  siblingConcepts?: readonly string[];
  /**
   * The unit, currency or scale the mapping AI read in the column NAME (its `unitHint`): `kg`, `ng/mL`, `min`, `EUR`, in
   * whatever words the source used. The AI reads it because the source chose the name, its language and its abbreviations.
   */
  unitHint?: string | null;
  /** A currency or unit marker the column's VALUES carry ("€1,200" → `eur`; ValueProfile.detectedUnit). */
  detectedUnit?: string | null;
}

/** An ISO 4217 code, upper case, when the text is one (`eur`, ` EUR `), else null. */
function currencyCode(text: string | null | undefined): string | null {
  const t = (text ?? '').trim().toLowerCase();
  return CURRENCY_TOKENS.has(t) ? t.toUpperCase() : null;
}

/**
 * Spellings of one unit, folded to its standard symbol (SI and UCUM, an external standard, so a fixed table is the right
 * tool). Only these are folded; any other unit is kept as the source wrote it, and a spelling the table does not know is
 * folded by AI #7 where it clustered the unit field's values (apps/web/lib/mcp/measure-units.ts reads its approved
 * aliases). Units are compared as recorded, so an unlisted spelling of a listed unit ("Minuten") only keeps two totals
 * apart that could have been one: never the reverse.
 *
 * Each entry: the symbol, the spellings matched in any case (`kwh` matches `KWH`, `kWh`, `Kwh`), and the spellings matched
 * only as written. ⚠ A symbol whose prefix changes with its case is matched only as written (2026-11-21): `MWh` is a
 * megawatt-hour and `mWh` a milliwatt-hour, a factor of a billion, so a case-blind fold would add them. `MM` means
 * millions in finance and `mm` millimetres, so `mm` is matched only as written too.
 */
const UNIT_SPELLINGS: ReadonlyArray<readonly [string, readonly string[], (readonly string[])?]> = [
  ['s', ['s', 'sec', 'secs', 'second', 'seconds']],
  ['min', ['min', 'mins', 'minute', 'minutes']],
  ['h', ['h', 'hr', 'hrs', 'hour', 'hours']],
  ['d', ['d', 'day', 'days']],
  ['%', ['%', 'percent', 'pct', 'percentage']],
  ['kg', ['kg', 'kgs', 'kilogram', 'kilograms']],
  ['g', ['g', 'gram', 'grams']],
  ['mg', ['mg', 'milligram', 'milligrams']],
  ['lb', ['lb', 'lbs', 'pound', 'pounds']],
  ['oz', ['oz', 'ounce', 'ounces']],
  ['t', ['tonne', 'tonnes', 'metric ton', 'metric tons'], ['t']],
  ['L', ['l', 'litre', 'litres', 'liter', 'liters']],
  ['mL', ['ml', 'millilitre', 'millilitres', 'milliliter', 'milliliters']],
  ['m³', ['m3', 'm^3', 'm³', 'cubic metre', 'cubic metres', 'cubic meter', 'cubic meters', 'cbm']],
  ['gal', ['gal', 'gals', 'gallon', 'gallons']],
  ['ng/mL', ['ng/ml']],
  ['pg/mL', ['pg/ml']],
  ['mg/mL', ['mg/ml']],
  ['bp', ['bp', 'base pair', 'base pairs']],
  ['km', ['km', 'kms', 'kilometre', 'kilometres', 'kilometer', 'kilometers']],
  ['m', ['metre', 'metres', 'meter', 'meters'], ['m']],
  ['cm', ['cm', 'centimetre', 'centimetres', 'centimeter', 'centimeters']],
  ['mm', ['millimetre', 'millimetres', 'millimeter', 'millimeters'], ['mm']],
  ['mi', ['mile', 'miles'], ['mi']],
  ['ft', ['ft', 'foot', 'feet']],
  ['Wh', ['wh', 'watt hour', 'watt hours', 'watt-hour', 'watt-hours']],
  ['kWh', ['kwh', 'kw h', 'kw-h', 'kw·h', 'kilowatt hour', 'kilowatt hours', 'kilowatt-hour', 'kilowatt-hours']],
  ['MWh', ['megawatt hour', 'megawatt hours', 'megawatt-hour', 'megawatt-hours'], ['MWh', 'MWH']],
  ['GWh', ['gwh', 'gigawatt hour', 'gigawatt hours', 'gigawatt-hour', 'gigawatt-hours']],
  ['W', ['w', 'watt', 'watts']],
  ['kW', ['kw', 'kilowatt', 'kilowatts']],
  ['MW', ['megawatt', 'megawatts'], ['MW']],
  ['J', ['j', 'joule', 'joules']],
  ['kJ', ['kj', 'kilojoule', 'kilojoules']],
  ['MJ', ['megajoule', 'megajoules'], ['MJ']],
  ['therm', ['therm', 'therms', 'thm']],
  ['BTU', ['btu', 'btus', 'british thermal unit', 'british thermal units']],
  ['MMBtu', ['mmbtu', 'mmbtus']],
  ['KB', ['kilobyte', 'kilobytes'], ['KB', 'kB']],
  ['MB', ['megabyte', 'megabytes'], ['MB']],
  ['GB', ['gigabyte', 'gigabytes'], ['GB']],
  ['TB', ['terabyte', 'terabytes'], ['TB']],
  ['each', ['ea', 'each', 'pc', 'pcs', 'piece', 'pieces']],
];
const UNIT_SYMBOL = new Map(UNIT_SPELLINGS.flatMap(([symbol, spellings]) => spellings.map((s) => [s, symbol] as const)));
const UNIT_SYMBOL_EXACT = new Map(UNIT_SPELLINGS.flatMap(([symbol, , exact]) => (exact ?? []).map((s) => [s, symbol] as const)));

/** The standard symbol of a unit spelling the table knows (`KWH` → `kWh`, `MWH` → `MWh`), else null. */
export function standardUnitSymbol(text: string): string | null {
  const t = text.trim().replace(/\s+/g, ' ');
  return UNIT_SYMBOL_EXACT.get(t) ?? UNIT_SYMBOL.get(t.toLowerCase()) ?? null;
}

/**
 * ISO 4217 currency codes: the current list, the codes withdrawn since 1999 that old records still carry (DEM, FRF, HRK,
 * VEF), and RMB, the common name of CNY. An external standard, so a fixed list is the right tool; it decides only whether
 * a value with the SHAPE of a code (three letters) is one.
 */
const ISO_4217 = new Set((
  'AED AFN ALL AMD ANG AOA ARS AUD AWG AZN BAM BBD BDT BGN BHD BIF BMD BND BOB BOV BRL BSD BTN BWP BYN BZD CAD CDF CHE CHF '
  + 'CHW CLF CLP CNY COP COU CRC CUC CUP CVE CZK DJF DKK DOP DZD EGP ERN ETB EUR FJD FKP GBP GEL GHS GIP GMD GNF GTQ GYD HKD '
  + 'HNL HTG HUF IDR ILS INR IQD IRR ISK JMD JOD JPY KES KGS KHR KMF KPW KRW KWD KYD KZT LAK LBP LKR LRD LSL LYD MAD MDL MGA '
  + 'MKD MMK MNT MOP MRU MUR MVR MWK MXN MXV MYR MZN NAD NGN NIO NOK NPR NZD OMR PAB PEN PGK PHP PKR PLN PYG QAR RON RSD RUB '
  + 'RWF SAR SBD SCR SDG SEK SGD SHP SLE SOS SRD SSP STN SVC SYP SZL THB TJS TMT TND TOP TRY TTD TWD TZS UAH UGX USD USN UYI '
  + 'UYU UYW UZS VED VES VND VUV WST XAF XAG XAU XBA XBB XBC XBD XCD XCG XDR XOF XPD XPF XPT XSU XTS XUA XXX YER ZAR ZMW ZWG '
  // Withdrawn, still found in records: the euro's predecessors and later replacements.
  + 'ATS BEF CYP DEM EEK ESP FIM FRF GRD IEP ITL LTL LUF LVL MTL NLG PTE SIT SKK HRK BYR GHC MRO SLL STD TRL VEF ZMK ZWL '
  + 'RMB'
).split(' '));

/** An ISO 4217 code, upper case, when the text is one in any case (`eur`, `Usd`), else null. */
export function iso4217Code(text: string | null | undefined): string | null {
  const t = (text ?? '').trim().toUpperCase();
  return /^[A-Z]{3}$/.test(t) && ISO_4217.has(t) ? t : null;
}

/** A currency sign that names exactly one currency, as its ISO code (`€` → EUR); `$` names several, so none. */
export function currencyOfSign(text: string | null | undefined): string | null {
  return CURRENCY_SIGNS[(text ?? '').trim()] ?? null;
}

/**
 * A value that cannot name a unit or a currency, whatever language the source writes in: it holds no letter, no currency
 * sign and no unit symbol (`63`, `63.00`, `0`, `-`, `1,200`). Measured on prod 2026-11-21: `currency.code` held 63, 63.00
 * and 0 on some purchase orders (the amount written into the currency column), and `quantity.unit` held 1. A structural
 * check, so it holds for every tenant and language; whether a WORD names a unit ("Unknown", "Kilowattstunden") is judged
 * by AI (packages/ai integrity/unit-values.ts), never here.
 */
export function cannotNameAUnit(text: string | null | undefined): boolean {
  const t = (text ?? '').trim();
  if (t === '') return false; // empty: no unit stated, which is said apart (UNIT_NOT_STATED)
  return !/[\p{L}\p{Sc}%‰‱°µΩ℃℉′″²³]/u.test(t);
}

/** What a value of a unit or currency field is, by fixed standards alone. */
export type UnitValueStanding =
  | { kind: 'unit'; unit: string }
  | { kind: 'not_a_unit'; why: string }
  | { kind: 'unknown' };

/**
 * A value recorded in a unit or currency field (`currency.code`, `meter_reading.unit`), judged by fixed standards only:
 *  - a value that cannot name a unit (cannotNameAUnit) is not one;
 *  - in a currency field, an ISO 4217 code (any case) or a sign that names one currency is that currency, and three
 *    letters that are no ISO code are not a currency (the value has the shape of a code and is none);
 *  - in any other unit field, a spelling the unit table knows is its symbol;
 *  - anything else (a word: "Unknown", "Euro", "Kilowattstunden", "bottle") is `unknown`, for AI to judge.
 */
export function unitValueStanding(fieldConcept: string, value: string): UnitValueStanding {
  const t = value.trim();
  if (t === '') return { kind: 'unknown' };
  if (cannotNameAUnit(t)) return { kind: 'not_a_unit', why: `"${t}" holds no letter or unit sign, so it cannot name a unit or currency` };
  if (recordsCurrency(fieldConcept)) {
    const code = iso4217Code(t) ?? currencyOfSign(t);
    if (code) return { kind: 'unit', unit: code };
    if (/^[A-Za-z]{3}$/.test(t)) return { kind: 'not_a_unit', why: `"${t}" has the form of an ISO 4217 currency code and is none` };
    return { kind: 'unknown' };
  }
  const symbol = standardUnitSymbol(t);
  return symbol ? { kind: 'unit', unit: symbol } : { kind: 'unknown' };
}

/**
 * Why two values of a unit or currency field must NOT be read as one unit, or null when the fixed standards allow it
 * (2026-11-21). AI #7 clusters spellings of a field's values (value-clusterer.ts applies this to every merge it would make
 * for a unit field) and answers read its merges (measure-units.ts applies it again, whatever was stored):
 *  - a value that is no unit merges with nothing;
 *  - two values the standards both read, as different units or currencies (kWh and MWh, EUR and USD), stay apart;
 *  - a sign that names several currencies (`$`) is never read as one of them;
 *  - two short values that differ only in the case of their letters stay apart unless the unit table reads both as one
 *    symbol: in a unit symbol the case of a letter can change the unit (MWh is a megawatt-hour, mWh a milliwatt-hour).
 */
export function unitMergeVeto(fieldConcept: string, a: string, b: string): string | null {
  const x = a.trim();
  const y = b.trim();
  if (x === y) return null;
  const sx = unitValueStanding(fieldConcept, x);
  const sy = unitValueStanding(fieldConcept, y);
  if (sx.kind === 'not_a_unit') return sx.why;
  if (sy.kind === 'not_a_unit') return sy.why;
  if (sx.kind === 'unit' && sy.kind === 'unit') {
    return sx.unit === sy.unit ? null : `"${x}" (${sx.unit}) and "${y}" (${sy.unit}) are different ${recordsCurrency(fieldConcept) ? 'currencies' : 'units'}`;
  }
  const severalCurrencies = (t: string) => /^\p{Sc}+$/u.test(t) && !currencyOfSign(t);
  if (recordsCurrency(fieldConcept) && (severalCurrencies(x) || severalCurrencies(y))) {
    return `"${severalCurrencies(x) ? x : y}" is a sign used by several currencies, so it names none of them`;
  }
  if (x.toLowerCase() === y.toLowerCase() && Math.max(x.length, y.length) <= 5) {
    return `"${x}" and "${y}" differ only in the case of their letters, and in a unit symbol that can change the unit (MWh, mWh)`;
  }
  return null;
}

/** How an answer labels records whose unit or currency field holds a value that is no unit: `currency not recognised (63)`. */
export function unitNotRecognisedLabel(fieldConcept: string, value: string): string {
  return `${recordsCurrency(fieldConcept) ? 'currency' : 'unit'} not recognised (${value.trim()})`;
}
/** True for a label unitNotRecognisedLabel wrote. */
export function isUnitNotRecognisedLabel(unit: string): boolean {
  return /^(currency|unit) not recognised \(/.test(unit);
}

/**
 * A field that records a unit or currency, by the shape of its name: its kind of record or its own name is `currency`,
 * `currency_code`, `unit` or `uom` (`currency.code`, `cost.currency`, `meter_reading.unit`, `uom.code`). Concept names are
 * the platform's own vocabulary, so a structural check on them is the right tool (measure-provenance.ts reads units so).
 */
export function isUnitConcept(canonicalName: string): boolean {
  return /(^|\.)(currency|currency_code|unit|uom)(\.|$)/i.test(canonicalName);
}

/** A field that IS a currency: its kind of record is `currency`, or its own name is `currency` / `currency_code`. */
export function isCurrencyConcept(canonicalName: string): boolean {
  const [entity = '', field = ''] = canonicalName.toLowerCase().split('.');
  return entity === 'currency' || field === 'currency' || field === 'currency_code';
}

/** Words a field's own name ends in when it records the unit of another field (`concentration_unit`, `weight_uom`). */
const UNIT_WORDS = new Set(['unit', 'units', 'uom']);

/**
 * A field named for the field whose unit or currency it records (2026-11-22): its own name is `<stem>_unit` (`_units`,
 * `_uom`) or `<stem>_currency` (`_currency_code`), the stem naming that field. `reagent.concentration_unit` → unit, stem
 * `concentration`; `order.billing_currency` → currency, stem `billing`. Null for any other name, and for the exact shapes
 * `isUnitConcept` and `isCurrencyConcept` read (`meter_reading.unit`, `invoice.currency`: no stem). Concept names are the
 * platform's own vocabulary, written by its AI to one convention, so a structural reading of them is the right tool.
 * Measured on prod: compound splits wrote `reagent.concentration_unit` and `catalog_item.content_unit`, and a database
 * column mapped to `sample.quantity_unit`; none was read as a unit field, so their figures were added across units.
 */
export function unitFieldStem(canonicalName: string): { kind: 'unit' | 'currency'; stem: string[] } | null {
  const tokens = (canonicalName.split('.')[1] ?? '').toLowerCase().split('_').filter(Boolean);
  const last = tokens[tokens.length - 1];
  if (tokens.length >= 2 && UNIT_WORDS.has(last)) return { kind: 'unit', stem: tokens.slice(0, -1) };
  if (tokens.length >= 2 && last === 'currency') return { kind: 'currency', stem: tokens.slice(0, -1) };
  if (tokens.length >= 3 && last === 'code' && tokens[tokens.length - 2] === 'currency') return { kind: 'currency', stem: tokens.slice(0, -2) };
  return null;
}

/**
 * Does a unit field's stem name this figure? Its own name begins with the stem (`concentration` → `reagent.concentration`,
 * `content` → `catalog_item.content_value`), or its kind of record is the stem (`quantity` → `quantity.value`).
 */
function stemNamesFigure(stem: readonly string[], figureCanonicalName: string): boolean {
  const [entity = '', field = ''] = figureCanonicalName.toLowerCase().split('.');
  const e = entity.split('_').filter(Boolean);
  const f = field.split('_').filter(Boolean);
  const startsWith = (xs: readonly string[]) => stem.length > 0 && stem.length <= xs.length && stem.every((w, i) => xs[i] === w);
  return startsWith(f) || (e.length === stem.length && startsWith(e));
}

/** A field mapped on a table, with its semantic type when the caller knows it. */
export interface TableField {
  name: string;
  semanticType?: string | null;
}

/** A field that records a currency: one `isCurrencyConcept` reads, or one named for the money it records (`billing_currency`). */
export function recordsCurrency(canonicalName: string): boolean {
  return isCurrencyConcept(canonicalName) || unitFieldStem(canonicalName)?.kind === 'currency';
}

/** A name that may be a unit or currency field (no table needed). Where reading one as a unit field costs nothing if it is not. */
export function mayRecordAUnit(canonicalName: string): boolean {
  return isUnitConcept(canonicalName) || isCurrencyConcept(canonicalName) || unitFieldStem(canonicalName) !== null;
}

/**
 * The field on the same table that records THIS measure's unit on each record, or null (2026-11-21, widened 2026-11-22).
 *  - A field named for this figure, first (`unitFieldStem`: `reagent.concentration_unit` for `reagent.concentration`,
 *    `sample.quantity_unit` for `quantity.value`; for money, `order.shipping_currency` for `order.shipping_cost`). Only a
 *    field whose semantic type is given and is not a measure: a figure can be named `…_unit` too (`price_per_unit`). The
 *    longest stem wins, then the name.
 *  - Money: else any currency field (any kind of record: `invoice.currency` beside `cost.amount` is the currency of the row).
 *  - Any other measure: else a unit field of the measure's OWN kind of record (`meter_reading.unit` for
 *    `meter_reading.value`, `quantity.unit` for `quantity.on_hand`). A unit field of another kind of record most likely
 *    describes another measure on the table, and a currency field describes money: neither is this measure's unit.
 * A sibling given as a bare name has no known type, so it is read by the exact shapes only: the mapper passes names, and
 * answers, which pass types, read the rest at query time (no backfill is needed).
 */
export function perRecordUnitField(
  conceptCanonicalName: string,
  semanticType: string | null | undefined,
  siblings: ReadonlyArray<string | TableField>,
): string | null {
  const fields: TableField[] = siblings.map((s) => (typeof s === 'string' ? { name: s } : s));
  const names = fields.map((f) => f.name);
  const namedFor = (kind: 'unit' | 'currency'): string | null => fields
    .filter((f) => f.name !== conceptCanonicalName && f.semanticType != null && f.semanticType.toLowerCase() !== 'measure')
    .map((f) => ({ name: f.name, s: unitFieldStem(f.name) }))
    .filter((x): x is { name: string; s: { kind: 'unit' | 'currency'; stem: string[] } } => !!x.s && x.s.kind === kind && stemNamesFigure(x.s.stem, conceptCanonicalName))
    .sort((a, b) => b.s.stem.length - a.s.stem.length || (a.name < b.name ? -1 : a.name > b.name ? 1 : 0))[0]?.name ?? null;
  if (isMonetaryConcept(conceptCanonicalName, semanticType)) return namedFor('currency') ?? names.find(isCurrencyConcept) ?? null;
  if ((semanticType ?? '').toLowerCase() !== 'measure') return null;
  const entity = (conceptCanonicalName.split('.')[0] ?? '').toLowerCase();
  return namedFor('unit') ?? names.find((c) => c !== conceptCanonicalName && isUnitConcept(c) && !recordsCurrency(c)
    && (c.split('.')[0] ?? '').toLowerCase() === entity) ?? null;
}

/**
 * The unit and currency fields of one table (2026-11-22): every field of an exact unit or currency shape, and every field
 * that records the unit of a figure on the table (`perRecordUnitField`). A field named `…_unit` that names no figure on its
 * table (`catalog_item.display_unit` beside `catalog_item.amount`) is not one: nothing says which figure it is the unit of.
 * The anomaly scan, the cube generator's unit member and answers read units from this one set.
 */
export function unitFieldsOfTable(fields: ReadonlyArray<TableField>): Set<string> {
  const out = new Set(fields.filter((f) => isUnitConcept(f.name) || isCurrencyConcept(f.name)).map((f) => f.name));
  for (const f of fields) {
    if ((f.semanticType ?? '').toLowerCase() !== 'measure') continue;
    const u = perRecordUnitField(f.name, f.semanticType, fields);
    if (u) out.add(u);
  }
  return out;
}

/** Currency signs that name one currency each (an external standard). `$` names several, so it names none here. */
const CURRENCY_SIGNS: Readonly<Record<string, string>> = { '€': 'EUR', '£': 'GBP', '¥': 'JPY', '₹': 'INR', '₩': 'KRW', '₪': 'ILS' };

/**
 * A money column's unit hint split into its currency and what else the name states (a scale or a period: `thousands`,
 * `per month`), in the AI's words. "EUR" → EUR; "EUR thousands" → EUR and thousands; "per month" → its qualifier only;
 * "$" → nothing (a sign that names several currencies, and no scale).
 */
export function moneyHint(hint: string | null | undefined): { currency: string | null; qualifier: string | null } {
  // ⚠ A slash is "per" (2026-11-22): "USD/kWh" and "€/MWh" are one token each, so the currency was never read out of them
  // and money was recorded as `assumed:USD (€/MWh)`, a stated euro called an assumed dollar. "€/MWh" → EUR, per MWh.
  const t = (hint ?? '').trim().replace(/\s*\/\s*/g, ' / ');
  if (t === '') return { currency: null, qualifier: null };
  let currency: string | null = null;
  const rest: string[] = [];
  for (const token of t.split(/\s+/)) {
    if (token === '/') { rest.push('per'); continue; }
    const bare = token.replace(/^[^\p{L}\p{N}€£¥₹₩₪$%]+|[^\p{L}\p{N}€£¥₹₩₪$%]+$/gu, '');
    const code = currencyCode(bare) ?? CURRENCY_SIGNS[bare] ?? null;
    if (code && !currency) { currency = code; continue; }
    if (bare === '' || /^[$€£¥₹₩₪]+$/.test(bare)) continue;
    const word = token.replace(/^[([{]+|[)\]}]+$/g, '');
    if (word !== '') rest.push(word);
  }
  const words = rest.join(' ').replace(/^[\s/,;:()-]+|[\s/,;:()-]+$/g, '');
  if (!words || /^per$/i.test(words)) return { currency, qualifier: null };
  return { currency, qualifier: recordedUnit(words) };
}

/**
 * The currency or unit a marker written in a figure's value names (2026-11-22), as units are compared: `€` and `EUR` are
 * EUR, `$` (which names several currencies) is `$`, any other marker as recordedUnit records it. The anomaly scan groups a
 * column's markers by this to find one written in several currencies (apps/web lib/anomaly-scan.ts).
 */
export function unitOfMarker(marker: string): string {
  const t = marker.trim();
  return moneyHint(t).currency ?? recordedUnit(t) ?? t;
}

/** A unit as it is recorded: trimmed, one space between words, brackets dropped, a listed spelling folded. Null when empty. */
export function recordedUnit(text: string | null | undefined): string | null {
  const t = (text ?? '').trim().replace(/^[([{]\s*|\s*[)\]}]$/g, '').replace(/\s+/g, ' ').trim();
  if (t === '' || t.length > 32) return null;
  return currencyCode(t) ?? standardUnitSymbol(t) ?? t;
}

/**
 * The unit ONE RECORD names in its unit or currency field, as answers compare it (2026-11-21): a value that is no unit by
 * the fixed standards (unitValueStanding) or by an open finding of the anomaly scan (`notUnits`) is labelled as not
 * recognised, so "63" in a currency column is never shown as a currency called 63; a spelling AI #7 merged (`aliases`,
 * raw value as written → the canonical's name) is read as its canonical; then a currency field reads any ISO 4217 code,
 * and every field the unit table's symbols. Null for an empty value (no unit stated).
 */
export function unitOfRecordValue(
  fieldConcept: string,
  value: string,
  readings?: { notUnits?: ReadonlySet<string>; units?: ReadonlySet<string>; aliases?: ReadonlyMap<string, string> },
): string | null {
  const t = value.trim();
  if (t === '') return null;
  // A value a person said is a unit (a false positive on an AI #8 finding) is that unit, whatever a standard says.
  if (readings?.units?.has(t)) return recordedUnit(t) ?? t;
  const standing = unitValueStanding(fieldConcept, t);
  if (standing.kind === 'not_a_unit' || readings?.notUnits?.has(t)) return unitNotRecognisedLabel(fieldConcept, t);
  if (standing.kind === 'unit') return standing.unit;
  // A merge the fixed standards refuse is not read, whatever AI #7 stored (unitMergeVeto).
  const stored = readings?.aliases?.get(t);
  const canonical = stored !== undefined && unitMergeVeto(fieldConcept, t, stored) === null ? stored : undefined;
  const named = canonical !== undefined ? canonical.trim() : t;
  if (canonical !== undefined && canonical.trim() !== t) {
    // The canonical is judged like any value: AI #7 may have named a cluster by a spelling the table folds.
    const again = unitValueStanding(fieldConcept, named);
    if (again.kind === 'unit') return again.unit;
    if (again.kind === 'not_a_unit') return unitNotRecognisedLabel(fieldConcept, t);
  }
  return (recordsCurrency(fieldConcept) ? iso4217Code(named) : null) ?? recordedUnit(named);
}

/**
 * The branches of a unit or currency field's chart member (2026-11-21): for each spelling among the field's known values
 * that answers label otherwise than as written (unitOfRecordValue: `therms` → therm, `63` → currency not recognised (63)),
 * the label, keyed by the spelling lower-cased and trimmed, for the CASE WHEN every engine and the Nango driver evaluate as
 * they do AI #7's `_cid` member (`WHEN LOWER(TRIM(col)) = key THEN label`, apps/web/lib/cube/unit-label-member.ts).
 *
 * ⚠ THE KEY IGNORES CASE, SO A SPELLING WHOSE UNIT DEPENDS ON ITS CASE HAS NO BRANCH. `MWH` reads as MWh, but its key `mwh` is
 * also `mWh`, a milliwatt-hour. Such a value is shown as written, apart from every other: never as a unit it may not be.
 * The same holds for a short value (5 letters or fewer) labelled by AI #7's merge alone (unitMergeVeto's rule), and for a
 * key whose known values read as different labels. A value with no branch is shown as written: two spellings of one unit
 * may show apart, and two units never show as one.
 */
export function unitLabelBranches(
  fieldConcept: string,
  values: Iterable<string>,
  readings?: { notUnits?: ReadonlySet<string>; units?: ReadonlySet<string>; aliases?: ReadonlyMap<string, string> },
): Array<{ key: string; label: string }> {
  const standingOf = (s: string) => {
    const st = unitValueStanding(fieldConcept, s);
    return st.kind === 'unit' ? `unit:${st.unit}` : st.kind;
  };
  const byKey = new Map<string, { labels: Set<string>; branch: boolean; unsafe: boolean }>();
  for (const v of values) {
    const t = v.trim();
    if (t === '') continue;
    const label = unitOfRecordValue(fieldConcept, t, readings) ?? t;
    const key = t.toLowerCase();
    const entry = byKey.get(key) ?? { labels: new Set<string>(), branch: false, unsafe: false };
    byKey.set(key, entry);
    entry.labels.add(label);
    if (label === t) continue;
    entry.branch = true;
    if (isUnitNotRecognisedLabel(label)) continue; // a value that names no unit names none in any case
    const own = standingOf(t);
    const caseBlind = standingOf(t.toLowerCase()) === own && standingOf(t.toUpperCase()) === own;
    if (own.startsWith('unit:') ? !caseBlind : (!caseBlind || t.length <= 5)) entry.unsafe = true;
  }
  const out: Array<{ key: string; label: string }> = [];
  for (const [key, e] of byKey) {
    if (!e.branch || e.unsafe || e.labels.size !== 1) continue;
    out.push({ key, label: [...e.labels][0] });
  }
  return out.sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
}

/**
 * Decide the unit to record for one mapped column.
 *  - MONEY: a currency column on the table, then a code in the column name, then a currency the AI read in the name or the
 *    values carry; failing all of them `assumed:USD` (a product decision, marked as assumed).
 *  - ANY OTHER MEASURE (2026-11-20): the unit the AI read in the name, else one the values carry; else null, "not stated".
 *    The answer path keeps figures in different recorded units apart (apps/web/lib/mcp/measure-units.ts), so a column whose
 *    unit is recorded no longer needs a person to keep it from being added to another unit.
 *  - Not a measure: null. A dimension is not added up, and a unit claimed for it would be a claim nothing needs.
 */
export function detectSourceUnit(input: DetectUnitInput): string | null {
  const siblings = input.siblingConcepts ?? [];
  if (isMonetaryConcept(input.conceptCanonicalName, input.semanticType)) {
    // A scale or period the name states beside the currency (2026-11-21): a column in thousands, or per month, is not
    // added to one in plain units, or per year.
    const hint = moneyHint(input.unitHint);
    // What the values carry is read the same way: "$0.12/kWh" is a currency and a rate, `usd per kWh` (value-profile.ts).
    const values = moneyHint(input.detectedUnit);
    const qualifier = hint.qualifier ?? values.qualifier;
    const q = qualifier ? ` (${qualifier})` : '';
    const perRecord = input.siblingCurrencyConcept ?? perRecordUnitField(input.conceptCanonicalName, input.semanticType, siblings);
    if (perRecord) return `${PER_ROW_PREFIX}${perRecord}${q}`;
    const named = currencyFromColumnName(input.sourceColumn) ?? hint.currency ?? values.currency;
    if (named) return `${named}${q}`;
    return `${ASSUMED_PREFIX}${DEFAULT_CURRENCY}${q}`;
  }
  if ((input.semanticType ?? '').toLowerCase() !== 'measure') return null;
  // A unit field of the measure's own kind of record on the table states the unit of each record: it beats the name.
  const perRecord = perRecordUnitField(input.conceptCanonicalName, input.semanticType, siblings);
  if (perRecord) return `${PER_ROW_PREFIX}${perRecord}`;
  return rateOrUnit(input.unitHint) ?? rateOrUnit(input.detectedUnit);
}

/**
 * A non-money measure's unit as written, with a currency rate read whole (2026-11-22): "$/kWh" and "usd per kWh" are
 * `USD per kWh`, the same unit however the source wrote it; any other unit as recordedUnit records it ("mg/mL", "kg").
 */
function rateOrUnit(text: string | null | undefined): string | null {
  const h = moneyHint(text);
  if (h.currency && h.qualifier && /^per\s/i.test(h.qualifier)) return `${h.currency} ${h.qualifier}`;
  return recordedUnit(text);
}

/**
 * A recorded unit read back into its parts: the per-record field, the unit (an ISO currency or any other unit), whether it
 * is the money default, and the qualifier money carries. Null for no unit.
 */
export function parseRecordedUnit(recorded: string | null | undefined): {
  perRecordField: string | null; unit: string | null; assumed: boolean; qualifier: string | null;
} | null {
  if (!recorded) return null;
  let t = recorded;
  const assumed = t.startsWith(ASSUMED_PREFIX);
  if (assumed) t = t.slice(ASSUMED_PREFIX.length);
  let qualifier: string | null = null;
  const m = /^(.*?) \((.+)\)$/.exec(t);
  if (m) { t = m[1]; qualifier = m[2]; }
  if (t.startsWith(PER_ROW_PREFIX)) return { perRecordField: t.slice(PER_ROW_PREFIX.length), unit: null, assumed: false, qualifier };
  return { perRecordField: null, unit: t, assumed, qualifier };
}

/** True when a recorded unit is a DEFAULT rather than something the source stated. */
export function isAssumedUnit(unit: string | null | undefined): boolean {
  return typeof unit === 'string' && unit.startsWith(ASSUMED_PREFIX);
}

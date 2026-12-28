'use strict';

const { resolveMetadata } = require('./inventory-metadata');
const { uniqueSkus, variantKey } = require('./inventory-size-history');
const { variantColour, sizeLabel } = require('../public/inventory-view-model');
const limit = { spaces: 5000, days: 90 };

function planInputs(values) {
  const { spaces, days } = values;
  if (!/^\d+$/.test(String(spaces)) || Number(spaces) < 1 || Number(spaces) > limit.spaces) return null;
  if (!/^\d+$/.test(String(days)) || Number(days) < 1 || Number(days) > limit.days) return null;
  return { spaces: Number(spaces), days: Number(days) };
}

// Only catalogue labels enter this index. Inventory levels and balances are
// deliberately unused, including when a sold variant has no stock today.
function catalogueIndex(items, physical, purchases) {
  const physicalByHandle = new Map(physical.map(product => [product.handle, product]));
  const comparableByProduct = new Map();
  const skuKey = sku => String(sku || '').trim().toUpperCase();
  for (const item of items) {
    const product = item.product;
    if (!product?.handle) continue;
    if (!comparableByProduct.has(product.handle)) comparableByProduct.set(product.handle, { product, purchases: [] });
    comparableByProduct.get(product.handle).purchases.push(...(purchases.get(skuKey(item.sku)) || []));
  }
  for (const [handle, comparable] of comparableByProduct) {
    comparable.labels = resolveMetadata(comparable.product, physicalByHandle.get(handle), comparable.purchases);
  }

  const byVariant = new Map(), bySku = new Map(), unique = uniqueSkus(items);
  for (const item of items) {
    const product = item.product;
    const labels = comparableByProduct.get(product?.handle)?.labels;
    if (labels?.collection !== 'SANKI Casuals' || labels.category === 'Uncategorized') continue;
    const sku = skuKey(item.sku), variantId = variantKey(item.variantId);
    const prior = physicalByHandle.get(product.handle)?.variants?.find(v => sku && skuKey(v.sku) === sku);
    const explicitSize = item.size || prior?.size;
    const candidateSizes = explicitSize ? [explicitSize] : String(item.variant || '').split(/\s+\/\s+/);
    const size = candidateSizes.map(sizeLabel).find(option => option.family !== 'other' || option.label === 'One size');
    const colour = variantColour({ ...item, colour: item.colour || prior?.colour }, product);
    if (!size || !colour) continue;
    const fit = labels.fit || (labels.productType !== labels.category && labels.productType !== 'Uncategorized' ? labels.productType : '');
    const audience = labels.gender;
    const category = labels.category;
    const groupKey = JSON.stringify([audience, category, fit, size.family].map(value => value.toLowerCase()));
    const variant = { groupKey, category, audience, fit, colour, size, design: product.handle };
    if (variantId) byVariant.set(variantId, variant);
    if (unique.has(sku)) bySku.set(sku, variant);
  }
  return { byVariant, bySku };
}

function salesGroups(lines, index) {
  const groups = new Map();
  for (const sale of lines) {
    const option = sale.variantId ? index.byVariant.get(sale.variantId) : index.bySku.get(sale.sku);
    if (!option) continue;
    const { groupKey, category, audience, fit, colour, size, design } = option;
    if (!groups.has(groupKey)) groups.set(groupKey, { category, audience, fit, units: 0, designs: new Map(), dates: new Set(), colours: new Map() });
    const group = groups.get(groupKey);
    group.units += sale.qty;
    group.designs.set(design, (group.designs.get(design) || 0) + sale.qty);
    group.dates.add(sale.day);
    if (!group.colours.has(colour)) group.colours.set(colour, { colour, units: 0, sizes: new Map() });
    const colourSales = group.colours.get(colour);
    colourSales.units += sale.qty;
    if (!colourSales.sizes.has(size.label)) colourSales.sizes.set(size.label, { ...size, units: 0 });
    colourSales.sizes.get(size.label).units += sale.qty;
  }
  return [...groups.values()];
}

// Largest remainder preserves whole pieces and the requested total.
function apportion(total, weights) {
  const sum = weights.reduce((n, weight) => n + weight, 0);
  const quotas = weights.map(weight => total * weight / sum);
  const counts = quotas.map(Math.floor);
  const remaining = total - counts.reduce((n, count) => n + count, 0);
  const byRemainder = quotas.map((quota, index) => ({ index, remainder: quota - counts[index] }))
    .sort((a, b) => b.remainder - a.remainder || a.index - b.index);
  for (const { index } of byRemainder.slice(0, remaining)) counts[index]++;
  return counts;
}

function recommendColours(group, pieces) {
  const colours = [...group.colours.values()].sort((a, b) => b.units - a.units || a.colour.localeCompare(b.colour));
  const count = Math.max(1, Math.min(3, Math.floor(pieces / 4), colours.filter(colour => colour.units >= 2).length));
  const chosen = colours.slice(0, count);
  // Give every chosen colour enough pieces to represent more than one size.
  const colourQty = apportion(pieces - 2 * (count - 1), chosen.map(colour => colour.units));
  return chosen.flatMap((colour, i) => {
    const qty = colourQty[i] + (i ? 2 : 0);
    if (!qty) return [];
    const sizes = [...colour.sizes.values()].sort((a, b) => b.units - a.units || a.rank - b.rank || a.label.localeCompare(b.label));
    const covered = Math.min(3, qty, sizes.length);
    const quantities = apportion(qty - covered, sizes.map(size => size.units));
    const mix = sizes.map((size, index) => ({
      label: size.label, rank: size.rank, pieces: quantities[index] + (index < covered ? 1 : 0)
    })).filter(size => size.pieces).sort((a, b) => a.rank - b.rank || a.label.localeCompare(b.label));
    return [{ colour: colour.colour, pieces: qty, sizes: mix.map(({ label, pieces }) => ({ label, pieces })) }];
  });
}

function buildFreshPlan(inputs, evidence, { items, physical = [], purchases = new Map() }) {
  const { spaces, days } = inputs;
  const { since, until, sampleDays } = evidence;
  const plan = { spaces, days, since, until, sampleDays, pieces: 0, spacesLeft: spaces, designs: [], reason: '' };
  if (sampleDays < 14) return { ...plan, reason: 'There are fewer than 14 complete days of sales to plan from.' };

  const groups = salesGroups(evidence.lines, catalogueIndex(items, physical, purchases))
    .filter(group => group.designs.size >= 2 && group.dates.size >= 2)
    .map(group => ({ ...group, target: Math.floor(group.units * days / sampleDays) }))
    .filter(group => group.target > 0)
    .sort((a, b) => b.target - a.target || b.units - a.units || a.category.localeCompare(b.category));

  if (!groups.length) return { ...plan, reason: 'The sales history does not support a fresh buy for this many days.' };
  // Limit single-piece buying across many categories. Small requests can still
  // return a focused trial in the category with the strongest demand.
  const candidates = groups.filter((group, index) => index === 0 || group.target >= 3).slice(0, Math.max(1, Math.floor(spaces / 3)));
  const total = Math.min(spaces, candidates.reduce((sum, group) => sum + group.target, 0));
  const allocation = apportion(total, candidates.map(group => group.target));

  for (const [index, group] of candidates.entries()) {
    const qty = allocation[index];
    if (!qty) continue;
    const past = [...group.designs.values()].sort((a, b) => a - b);
    const depth = Math.min(12, Math.max(4, past[Math.floor((past.length - 1) / 2)]));
    const count = Math.ceil(qty / depth);
    const quantities = apportion(qty, Array(count).fill(1));
    for (const pieces of quantities) {
      plan.designs.push({ category: group.category, audience: group.audience, fit: group.fit,
        pieces, colours: recommendColours(group, pieces) });
    }
  }
  plan.pieces = total;
  plan.spacesLeft = spaces - total;
  return plan;
}

module.exports = { planInputs, buildFreshPlan };

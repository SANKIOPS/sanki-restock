'use strict';

const OWNER_TAG = 'SANKI Trouser Audience: Men';
const MEN_TAG = 'SANKI Gender: Men';
const WOMEN_TAG = 'SANKI Gender: Women';
const CATEGORY_TAG = 'SANKI Category: Trousers';
const LINE_TAG = 'SANKI Collection: SANKI Casuals';
const GENDER_TAG = /^sanki gender:/i;
const MAX_SELECTION = 20;

function productTags(value) {
  return (Array.isArray(value) ? value : String(value || '').split(','))
    .map(tag => tag.trim()).filter(Boolean);
}

function trouserAudience(value) {
  const tags = new Set(productTags(value).map(tag => tag.toLowerCase()));
  if (!tags.has(CATEGORY_TAG.toLowerCase()) || !tags.has(LINE_TAG.toLowerCase())) return null;
  const women = tags.has(WOMEN_TAG.toLowerCase());
  const men = tags.has(MEN_TAG.toLowerCase());
  const moved = men && !women && !tags.has('sanki gender: unisex') && tags.has(OWNER_TAG.toLowerCase());
  return { women, men, moved };
}

function reject(message, status) {
  const error = new Error(message);
  error.status = status;
  throw error;
}

const COLLECTIONS_QUERY = `query TrouserAudienceCollections {
  women: collectionByHandle(handle:"sanki-casuals-women"){id ruleSet{appliedDisjunctively}}
  men: collectionByHandle(handle:"sanki-casuals-men"){id ruleSet{appliedDisjunctively}}
  womenTrousers: collectionByHandle(handle:"sanki-casuals-women-trousers"){id ruleSet{appliedDisjunctively rules{column relation condition}}}
  menTrousers: collectionByHandle(handle:"sanki-casuals-men-trousers"){id ruleSet{appliedDisjunctively rules{column relation condition}}}
}`;

const PRODUCTS_QUERY = `query TrouserAudienceProducts(
  $ids:[ID!]!, $women:ID!, $men:ID!, $womenTrousers:ID!, $menTrousers:ID!
) {
  nodes(ids:$ids){... on Product {
    id handle title tags gender:metafield(namespace:"custom",key:"gender"){value type}
    women:inCollection(id:$women) men:inCollection(id:$men)
    womenTrousers:inCollection(id:$womenTrousers) menTrousers:inCollection(id:$menTrousers)
  }}
}`;

const MOVE_MUTATION = `mutation MoveTrouserToMen($product:ProductUpdateInput!){
  productUpdate(product:$product){
    product{id tags gender:metafield(namespace:"custom",key:"gender"){value}}
    userErrors{field message}
  }
}`;

function hasExpectedRules(collection, gender) {
  const rules = collection?.ruleSet?.rules;
  return collection?.id && collection.ruleSet?.appliedDisjunctively === false &&
    rules?.length === 3 && [CATEGORY_TAG, LINE_TAG, gender].every(tag =>
      rules.some(rule => rule.column === 'TAG' && rule.relation === 'EQUALS' && rule.condition === tag));
}

async function moveTrousersToMen(query, productIds) {
  if (!Array.isArray(productIds) || !productIds.length || productIds.length > MAX_SELECTION ||
      productIds.some(id => typeof id !== 'string' || !/^gid:\/\/shopify\/Product\/\d+$/.test(id))) {
    reject(`Select between 1 and ${MAX_SELECTION} valid trouser listings.`, 400);
  }
  const ids = [...new Set(productIds)];
  const collections = await query(COLLECTIONS_QUERY);
  if (!collections.women?.id || collections.women.ruleSet !== null ||
      !collections.men?.id || collections.men.ruleSet !== null ||
      !hasExpectedRules(collections.womenTrousers, WOMEN_TAG) ||
      !hasExpectedRules(collections.menTrousers, MEN_TAG)) {
    reject('The Shopify Women and Men collections are configured differently. No trousers were moved.', 409);
  }
  const collectionIds = Object.fromEntries(Object.entries(collections).map(([key, value]) => [key, value.id]));
  if (new Set(Object.values(collectionIds)).size !== 4) reject('The Shopify collection mapping could not be verified.', 409);
  const response = await query(PRODUCTS_QUERY, { ids, ...collectionIds });
  const byId = new Map((response.nodes || []).filter(Boolean).map(product => [product.id, product]));
  for (const id of ids) {
    const product = byId.get(id);
    const audience = trouserAudience(product?.tags);
    // Some older inventory records still say Women after the storefront moved to Men.
    // Confirming Men again reconciles those records without adding a second listing.
    if (!product || (!audience?.women && !audience?.men)) {
      reject('One or more selected listings could not be confirmed as SANKI Casuals trousers. Refresh and select again.', 409);
    }
    if (product.gender?.type && product.gender.type !== 'single_line_text_field') {
      reject(`The Shopify gender field for ${product.title} needs review before it can be moved.`, 409);
    }
  }

  const moved = [], failed = [];
  for (const id of ids) {
    const { handle, title, tags, gender, women, men } = byId.get(id);
    try {
      if (!trouserAudience(tags).moved || gender?.value !== 'Men' || women || !men) {
        const product = { id, tags: productTags(tags).filter(tag =>
          !GENDER_TAG.test(tag) && tag.toLowerCase() !== OWNER_TAG.toLowerCase()).concat(MEN_TAG, OWNER_TAG),
        metafields: [{ namespace: 'custom', key: 'gender', type: 'single_line_text_field', value: 'Men' }] };
        if (!men) product.collectionsToJoin = [collectionIds.men];
        if (women) product.collectionsToLeave = [collectionIds.women];
        const { productUpdate } = await query(MOVE_MUTATION, { product });
        const errors = productUpdate?.userErrors || [];
        if (errors.length) throw new Error(errors.map(error => error.message).join('. '));
        if (productUpdate?.product?.id !== id || !trouserAudience(productUpdate.product.tags)?.moved ||
            productUpdate.product.gender?.value !== 'Men') throw new Error('Shopify did not confirm the new audience.');
      }
      moved.push({ id, handle, title });
    } catch (error) {
      failed.push({ id, handle, title, error: String(error.message || error).slice(0, 250) });
    }
  }

  // Rule-based collection membership can lag behind the saved product and tags.
  let storefrontPending = moved.length;
  if (moved.length) {
    try {
      const latest = await query(PRODUCTS_QUERY, { ids: moved.map(product => product.id), ...collectionIds });
      const confirmed = new Set((latest.nodes || []).filter(product =>
        product?.men && !product.women && product.menTrousers && !product.womenTrousers &&
        trouserAudience(product.tags)?.moved && product.gender?.value === 'Men').map(product => product.id));
      storefrontPending = moved.filter(product => !confirmed.has(product.id)).length;
    } catch (_) { /* The saved move can still be reported while storefront membership catches up. */ }
  }
  return { moved, failed, storefrontPending };
}

module.exports = { moveTrousersToMen, trouserAudience };

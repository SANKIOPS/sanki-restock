'use strict';

const express = require('express');
const plan = require('../config/store-launch-plan.json');
const physicalCatalogue = require('../public/inventory-data.json');

function text(value) { return String(value == null ? '' : value).trim(); }

function destinationFor(product, source = plan) {
  const collection = text(product && product.collection).toLowerCase();
  const match = source.destinations.find(destination => text(destination.collection).toLowerCase() === collection);
  return match ? match.name : '';
}

function audit(products = physicalCatalogue, source = plan) {
  const destinations = source.destinations.map(destination => ({
    name: destination.name,
    collection: destination.collection,
    products: 0,
    skus: 0,
    pieces: 0
  }));
  const byName = new Map(destinations.map(destination => [destination.name, destination]));
  const exceptions = [];
  for (const product of products) {
    const destination = destinationFor(product, source);
    const row = byName.get(destination);
    if (!row) {
      exceptions.push({
        handle: text(product && product.handle),
        title: text(product && product.title),
        collection: text(product && product.collection) || 'Unclassified'
      });
      continue;
    }
    row.products += 1;
    row.skus += Array.isArray(product.variants) ? product.variants.length : 0;
    row.pieces += Number(product.totalQty) || 0;
  }
  return {
    products: products.length,
    destinations,
    exceptionCount: exceptions.length,
    exceptions
  };
}

function safePlan() {
  return {
    ...plan,
    active: false,
    status: 'inactive_draft',
    safeguards: {
      ...plan.safeguards,
      shopifyWritesEnabled: false,
      inventoryMovesEnabled: false,
      posChangesEnabled: false,
      receiptChangesEnabled: false,
      replenishmentChangesEnabled: false,
      explicitOwnerActivationRequired: true
    }
  };
}

const router = express.Router();
router.get('/api/owner/store-launch-plan', (req, res) => {
  const draft = safePlan();
  res.json({
    success: true,
    plan: draft,
    audit: audit(physicalCatalogue, draft),
    note: 'Draft only. Current SANKI billing, inventory, POS, receipts and replenishment remain unchanged.'
  });
});

module.exports = { router, audit, destinationFor, safePlan };

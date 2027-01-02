'use strict';

const builtIn = [
  { id: 'SANKI', name: 'SANKI' },
  { id: 'SAMAST', name: 'VARDHAN' },
  { id: 'PERSONAL', name: 'Gagan Sir Personal' }
];
const builtInIds = builtIn.map(book => book.id);
const isCustomId = value => /^ENTITY-\d{4,}$/.test(value);
const custom = store => Object.values(store?.accountingEntities || {}).filter(book => book && isCustomId(book.id));
const codes = store => builtInIds.concat(custom(store).map(book => book.id));
const names = (store, allowed) => Object.fromEntries(builtIn.concat(custom(store))
  .filter(book => allowed.includes(book.id)).map(book => [book.id, book.name]));

function create(store, name, actor, now) {
  if (typeof name !== 'string' || /[\p{C}\u2028\u2029]/u.test(name)) {
    throw Object.assign(Error('Enter a printable entity name.'), { status: 400 });
  }
  name = name.trim().replace(/\s+/gu, ' ');
  if (!name || name.length > 80) throw Object.assign(Error('Enter an entity name of up to 80 characters.'), { status: 400 });
  const key = name.normalize('NFKC').toLowerCase();
  const reserved = ['samast', 'personal', 'shared', 'all', 'all entities', 'sewak park hotel'];
  if (reserved.includes(key) || builtIn.concat(custom(store)).some(book => book.name.normalize('NFKC').toLowerCase() === key)) {
    throw Object.assign(Error('An entity with this name already exists or the name is reserved.'), { status: 409 });
  }
  store.accountingEntities ||= {};
  let sequence = Number(store.accountingEntitySeq) || 0;
  let id;
  do { id = 'ENTITY-' + String(++sequence).padStart(4, '0'); } while (Object.hasOwn(store.accountingEntities, id));
  store.accountingEntitySeq = sequence;
  const entity = { id, name, createdBy: actor, createdAt: now };
  store.accountingEntities[id] = entity;
  return entity;
}

function register(router, { read, save, audit, isOwner }) {
  const path = '/api/expenses/entities';
  function entityList(store) {
    return builtIn.map(book => ({ ...book, builtIn: true })).concat(custom(store));
  }
  router.get(path, (req, res) => {
    if (!isOwner(req)) return res.status(403).json({ success: false, error: 'Only the Owner can manage accounting entities.' });
    try {
      res.setHeader('Cache-Control', 'no-store');
      return res.json({ success: true, entities: entityList(read()) });
    } catch {
      return res.status(503).json({ success: false, error: 'Could not safely read the accounting entities.' });
    }
  });
  router.post(path, (req, res) => {
    if (!isOwner(req)) return res.status(403).json({ success: false, error: 'Only the Owner can create accounting entities.' });
    try {
      const store = read();
      const entity = create(store, req.body?.name, req.user.username, new Date().toISOString());
      audit(store, req, 'ACCOUNTING_ENTITY_CREATED', 'accounting_entity', entity.id, { nature: entity.id, after: entity });
      save(store);
      return res.status(201).json({ success: true, entity, entities: entityList(store) });
    } catch (error) {
      return res.status(error.status || 503).json({ success: false, error: error.status ? error.message : 'Could not safely save the accounting entity.' });
    }
  });
}

module.exports = { builtInIds, isCustomId, codes, names, create, register };

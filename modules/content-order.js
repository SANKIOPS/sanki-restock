'use strict';
const compare=(a,b)=>Number(a.entryNumber??a.number??a.scriptNumber??0)-Number(b.entryNumber??b.number??b.scriptNumber??0)||String(a.id||'').localeCompare(String(b.id||''));
module.exports={compare};

'use strict';
const value=n=>Number.isSafeInteger(n)&&n>0?n:null;
function parse(n){if(n===null||n===''||n===undefined)return null;if(value(n)===null)throw Object.assign(Error('Priority must be a positive whole number, or blank.'),{status:400});return n;}
const compare=(a,b)=>(value(a.priority)??Infinity)-(value(b.priority)??Infinity)||Number(a.entryNumber??a.number??a.scriptNumber)-Number(b.entryNumber??b.number??b.scriptNumber);
module.exports={parse,compare};

'use strict';
const shift=(date,days)=>new Date(Date.parse(date+'T12:00:00Z')+days*86400000).toISOString().slice(0,10);
function deadlines(s,slot){const saved=s.calendarWorkDeadlines?.[slot.id],custom=saved?.postingDate===slot.date?saved:null;return {slotId:slot.id,scriptId:slot.scriptId||'',targetCompletion:custom?.completion||custom?.approval||shift(slot.date,-1),shootDeadline:custom?.shoot||shift(slot.date,-3),editDeadline:custom?.edit||shift(slot.date,-2),approvalDeadline:custom?.approval||shift(slot.date,-1),deadlineOverride:!!custom};}
module.exports={deadlines};

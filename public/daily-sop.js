(function () {
  'use strict';
  const body = document.getElementById('tasks'), dateInput = document.getElementById('date'), error = document.getElementById('error');
  const addButton = document.getElementById('add-task'), addForm = document.getElementById('add-task-form'), saveButton = document.getElementById('save-task'), saved = document.getElementById('task-saved');
  let selectedDate = new URLSearchParams(location.search).get('date') || '', busy = false, initial = true;
  function fail(message) { error.textContent = message; error.hidden = false; }
  async function request(url, options) {
    const response = await fetch(url, options), data = await response.json();
    if (!response.ok || !data.success) throw new Error(data.error || 'Could not load SOP.');
    return data;
  }
  function render(data) {
    addButton.hidden = !data.owner;
    if (!data.owner) closeForm();
    selectedDate = data.date; dateInput.value = data.date; dateInput.min = data.startedOn; dateInput.max = data.today;
    const done = data.tasks.filter(t => t.status === 'Done').length;
    document.getElementById('summary').textContent = `${done} / ${data.tasks.length} Done`;
    body.replaceChildren();
    data.tasks.forEach(task => {
      const row = document.createElement('tr'); row.classList.toggle('overdue', task.overdue);
      const title = document.createElement('td'); title.textContent = task.title + (task.custom && task.ownerOnly ? ' — verified by Sir' : '');
      const time = document.createElement('td'); time.textContent = new Intl.DateTimeFormat('en-IN', { timeZone: 'Asia/Kolkata', hour: 'numeric', minute: '2-digit' }).format(new Date(task.completeBy));
      const cell = document.createElement('td'), select = document.createElement('select');
      select.setAttribute('aria-label', task.title + ' status');
      ['Pending', 'Done'].forEach(value => { const option = document.createElement('option'); option.value = value; option.textContent = value; select.append(option); });
      select.value = task.status; select.disabled = !task.canEdit; select.classList.toggle('done', task.status === 'Done');
      if (!task.canEdit) select.title = 'Sir must verify this task.';
      select.addEventListener('change', async () => {
        if (busy) { select.value = task.status; return; }
        busy = true; select.disabled = true; error.hidden = true;
        try { render(await request('/api/daily-sop/task', { method: 'PATCH', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ date: data.date, taskId: task.id, status: select.value }) })); window.dispatchEvent(new Event('daily-sop-updated')); }
        catch (err) { select.value = task.status; select.disabled = !task.canEdit; fail(err.message); }
        finally { busy = false; }
      });
      cell.append(select);
      if (task.completedAt) {
        const details = document.createElement('div'); details.className = 'completion-details';
        const completed = document.createElement('time'); completed.dateTime = task.completedAt;
        completed.textContent = 'Last completed: ' + new Intl.DateTimeFormat('en-IN', { timeZone: 'Asia/Kolkata', day: 'numeric', month: 'short', year: 'numeric', hour: 'numeric', minute: '2-digit' }).format(new Date(task.completedAt)) + ' IST';
        const person = document.createElement('span');
        const names = { prashant: 'Prashant', gaganlambasanki: 'Gagan Sir' };
        person.textContent = 'By ' + (names[String(task.completedBy || '').toLowerCase()] || task.completedBy || 'Unknown');
        details.append(completed, person); cell.append(details);
      }
      row.append(title, time, cell); body.append(row);
    });
  }
  function closeForm() { addForm.hidden = true; addButton.setAttribute('aria-expanded', 'false'); }
  addButton.addEventListener('click', () => {
    if (busy) return;
    addForm.hidden = !addForm.hidden; addButton.setAttribute('aria-expanded', String(!addForm.hidden));
    saved.hidden = true; error.hidden = true;
    if (!addForm.hidden) document.getElementById('task-name').focus();
  });
  document.getElementById('cancel-task').addEventListener('click', () => { if (!busy) { closeForm(); addButton.focus(); } });
  addForm.addEventListener('submit', async event => {
    event.preventDefault(); if (busy) return;
    busy = true; saveButton.disabled = true; error.hidden = true; saved.hidden = true;
    try {
      const data = await request('/api/daily-sop/tasks', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ title: document.getElementById('task-name').value, time: document.getElementById('task-time').value, ownerOnly: document.getElementById('task-verification').value === 'yes' }) });
      render(data); dateInput.dataset.followToday = 'true'; addForm.reset(); closeForm();
      saved.textContent = 'Task added to Prashant’s daily SOP.'; saved.hidden = false; addButton.focus();
    } catch (err) { fail(err.message); }
    finally { busy = false; saveButton.disabled = false; }
  });
  async function refresh() {
    if (busy || document.hidden || body.contains(document.activeElement)) return;
    busy = true;
    try {
      const data = await request('/api/daily-sop' + (selectedDate ? '?date=' + encodeURIComponent(selectedDate) : ''));
      // At midnight, move today's view to the new IST day. Explicit history stays on its selected date.
      if (!initial && dateInput.dataset.followToday === 'true' && data.date !== data.today) {
        render(await request('/api/daily-sop')); dateInput.dataset.followToday = 'true';
      } else { render(data); if (initial) dateInput.dataset.followToday = String(!selectedDate || data.date === data.today); }
      initial = false; error.hidden = true;
    } catch (err) { fail(err.message); }
    finally { busy = false; }
  }
  dateInput.addEventListener('change', () => { selectedDate = dateInput.value; dateInput.dataset.followToday = 'false'; refresh(); });
  refresh(); setInterval(refresh, 60000); document.addEventListener('visibilitychange', refresh);
})();

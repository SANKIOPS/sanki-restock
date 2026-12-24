(function (root) {
  'use strict';

  const previousName = 'SAMAST';
  const currentName = 'VARDHAN';
  const displayPattern = /https?:\/\/[^\s<>"']+|<\/?[a-z][^>]*>|\bSAMAST\/SAL[A-Z0-9-]*|\bSAMAST\b/gi;
  const originalContent = 'script, style, template, noscript, textarea, pre, code, [contenteditable]:not([contenteditable="false"])';
  const labelAttributes = ['aria-label', 'title', 'placeholder', 'alt', 'label'];

  function displayName(value) {
    return typeof value === 'string' && value.toUpperCase() === previousName ? currentName : value;
  }

  function displayText(value) {
    return typeof value === 'string' ? value.replace(displayPattern, displayName) : value;
  }

  function entityCode(value) {
    const code = String(value ?? '').trim().toUpperCase();
    return code === currentName ? previousName : code;
  }

  function presentText(node) {
    const current = node.nodeValue;
    const updated = displayText(current);
    if (current === updated) return;
    const parent = node.parentElement;
    // HTML uses an option's displayed text as its value when no value is set.
    if (parent?.tagName === 'OPTION' && !parent.hasAttribute('value')) parent.setAttribute('value', parent.value);
    node.nodeValue = updated;
  }

  function presentLabels(element) {
    for (const name of labelAttributes) {
      const current = element.getAttribute(name);
      const updated = displayText(current);
      if (current !== updated) element.setAttribute(name, updated);
    }
  }

  function observeLabels(document) {
    const { NodeFilter, MutationObserver } = document.defaultView;
    const rootElement = document.documentElement;
    function present(rootNode) {
      if (rootNode.nodeType !== 1 && rootNode.nodeType !== 3) return;
      const element = rootNode.nodeType === 1 ? rootNode : rootNode.parentElement;
      if (!element || element.closest(originalContent)) return;
      if (rootNode.nodeType === 3) return presentText(rootNode);
      presentLabels(element);
      const filter = NodeFilter;
      const nodes = document.createTreeWalker(element, filter.SHOW_ELEMENT | filter.SHOW_TEXT, {
        acceptNode(node) {
          return node.nodeType === 1 && node.matches(originalContent) ? filter.FILTER_REJECT : filter.FILTER_ACCEPT;
        }
      });
      while (nodes.nextNode()) {
        const node = nodes.currentNode;
        if (node.nodeType === 3) presentText(node);
        else presentLabels(node);
      }
    }
    present(rootElement);
    // Reports, ledger drawers and option lists can arrive after the initial render.
    // Visit only changed subtrees and label attributes. Form values and keys stay intact.
    const observer = new MutationObserver(records => {
      for (const record of records) {
        if (record.type === 'attributes') {
          if (!record.target.closest(originalContent)) presentLabels(record.target);
        } else if (record.type === 'characterData') {
          present(record.target);
        } else {
          for (const node of record.addedNodes) if (node.isConnected) present(node);
        }
      }
    });
    observer.observe(rootElement, { subtree: true, childList: true, characterData: true, attributes: true, attributeFilter: labelAttributes });
    return observer;
  }

  const api = { displayName, displayText, entityCode, observeLabels };
  if (typeof module === 'object' && module.exports) {
    module.exports = api;
  } else if (!root.SankiEntityNames) {
    root.SankiEntityNames = api;
    observeLabels(root.document);
  }
}(typeof window === 'undefined' ? globalThis : window));

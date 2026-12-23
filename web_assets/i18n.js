/* Lightweight zero-dependency i18n module (default: en, optional: fr). */
(function (global) {
  'use strict';

  const STORAGE_KEY = 'vod_ui_lang';
  const SUPPORTED_LANGS = ['en', 'fr'];
  const DEFAULT_LANG = 'en';

  const _dicts = {};
  const _listeners = [];
  let _lang = DEFAULT_LANG;
  let _initPromise = null;

  function _normalizeLang(code) {
    const c = String(code || '').trim().toLowerCase().slice(0, 2);
    return SUPPORTED_LANGS.includes(c) ? c : DEFAULT_LANG;
  }

  function _readStoredLang() {
    try {
      const saved = global.localStorage.getItem(STORAGE_KEY);
      if (saved) return _normalizeLang(saved);
    } catch (_) {}
    return DEFAULT_LANG;
  }

  function _storeLang(lang) {
    try {
      global.localStorage.setItem(STORAGE_KEY, lang);
    } catch (_) {}
  }

  async function _loadDict(lang) {
    const code = _normalizeLang(lang);
    if (_dicts[code]) return _dicts[code];
    try {
      const res = await fetch(`/locales/${code}.json`, {
        credentials: 'same-origin',
        cache: 'no-cache',
      });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const data = await res.json();
      if (data && typeof data === 'object') {
        _dicts[code] = data;
        return data;
      }
    } catch (_) {}
    _dicts[code] = _dicts[code] || {};
    return _dicts[code];
  }

  function _resolve(dict, key) {
    if (!dict || typeof key !== 'string') return undefined;
    const parts = key.split('.');
    let cur = dict;
    for (let i = 0; i < parts.length; i++) {
      if (cur && typeof cur === 'object' && Object.prototype.hasOwnProperty.call(cur, parts[i])) {
        cur = cur[parts[i]];
      } else {
        return undefined;
      }
    }
    return typeof cur === 'string' ? cur : undefined;
  }

  function _interpolate(template, params) {
    if (!params || typeof params !== 'object') return template;
    return template.replace(/\{([a-zA-Z0-9_]+)\}/g, (match, name) => {
      return Object.prototype.hasOwnProperty.call(params, name) && params[name] !== undefined && params[name] !== null
        ? String(params[name])
        : match;
    });
  }

  function t(key, params) {
    let val = _resolve(_dicts[_lang], key);
    if (val === undefined && _lang !== DEFAULT_LANG) {
      val = _resolve(_dicts[DEFAULT_LANG], key);
    }
    if (val === undefined) return String(key);
    return _interpolate(val, params);
  }

  function _syncDocumentMeta() {
    if (typeof document === 'undefined') return;
    document.documentElement.setAttribute('lang', _lang);
    const titleVal = _resolve(_dicts[_lang], 'app.title') || _resolve(_dicts[DEFAULT_LANG], 'app.title');
    if (titleVal) document.title = titleVal;
    document.querySelectorAll('[data-lang-btn]').forEach((btn) => {
      const active = btn.getAttribute('data-lang-btn') === _lang;
      btn.classList.toggle('active', active);
      btn.setAttribute('aria-pressed', active ? 'true' : 'false');
    });
  }

  function apply(root) {
    const scope = root || (typeof document !== 'undefined' ? document : null);
    if (!scope) return;

    scope.querySelectorAll('[data-i18n]').forEach((el) => {
      const key = el.getAttribute('data-i18n');
      if (key) el.textContent = t(key);
    });
    scope.querySelectorAll('[data-i18n-placeholder]').forEach((el) => {
      const key = el.getAttribute('data-i18n-placeholder');
      if (key) el.setAttribute('placeholder', t(key));
    });
    scope.querySelectorAll('[data-i18n-title]').forEach((el) => {
      const key = el.getAttribute('data-i18n-title');
      if (key) el.setAttribute('title', t(key));
    });
    scope.querySelectorAll('[data-i18n-aria-label]').forEach((el) => {
      const key = el.getAttribute('data-i18n-aria-label');
      if (key) el.setAttribute('aria-label', t(key));
    });
    scope.querySelectorAll('[data-i18n-tip]').forEach((el) => {
      const key = el.getAttribute('data-i18n-tip');
      if (key) el.setAttribute('data-tip', t(key));
    });
    scope.querySelectorAll('[data-i18n-label]').forEach((el) => {
      const key = el.getAttribute('data-i18n-label');
      if (key) el.setAttribute('label', t(key));
    });

    if (scope === document) {
      _syncDocumentMeta();
    }
  }

  async function init() {
    if (_initPromise) return _initPromise;
    _initPromise = (async () => {
      _lang = _readStoredLang();
      await _loadDict(DEFAULT_LANG);
      if (_lang !== DEFAULT_LANG) {
        await _loadDict(_lang);
      }
      apply(document);
      return _lang;
    })();
    return _initPromise;
  }

  async function setLang(lang) {
    const target = _normalizeLang(lang);
    await _loadDict(DEFAULT_LANG);
    if (target !== DEFAULT_LANG) {
      await _loadDict(target);
    }
    _lang = target;
    _storeLang(target);
    apply(document);
    _listeners.forEach((fn) => {
      try { fn(target); } catch (_) {}
    });
    return target;
  }

  function onChange(fn) {
    if (typeof fn === 'function' && !_listeners.includes(fn)) {
      _listeners.push(fn);
    }
  }

  function getLang() {
    return _lang;
  }

  const I18N = {
    init,
    t,
    apply,
    setLang,
    getLang,
    onChange,
    SUPPORTED_LANGS,
    DEFAULT_LANG,
  };

  global.I18N = I18N;
  global.t = t;
})(window);

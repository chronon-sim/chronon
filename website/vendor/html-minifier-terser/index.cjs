// SPDX-License-Identifier: MPL-2.0
'use strict';

let htmlMinifierPromise;

function normalizeOptions(options) {
  if (!options || typeof options !== 'object') {
    return options;
  }
  const normalized = {...options};
  if ('sortClassName' in normalized) {
    if (normalized.sortClassNames === undefined) {
      normalized.sortClassNames = normalized.sortClassName;
    }
    delete normalized.sortClassName;
  }
  const removeScriptType = normalized.removeScriptTypeAttributes;
  const removeStyleLinkType = normalized.removeStyleLinkTypeAttributes;
  if ('removeScriptTypeAttributes' in normalized || 'removeStyleLinkTypeAttributes' in normalized) {
    if (normalized.removeDefaultTypeAttributes === undefined) {
      normalized.removeDefaultTypeAttributes = Boolean(removeScriptType || removeStyleLinkType);
    }
    delete normalized.removeScriptTypeAttributes;
    delete normalized.removeStyleLinkTypeAttributes;
  }
  return normalized;
}

async function minify(value, options) {
  htmlMinifierPromise ??= import('html-minifier');
  const {minify: minifyHtml} = await htmlMinifierPromise;
  return minifyHtml(value, normalizeOptions(options));
}

module.exports = {minify};

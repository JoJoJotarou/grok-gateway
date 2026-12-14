// Authentic tree-shaken Lucide icons (MIT License, github.com/lucide-icons/lucide)
// Bundled locally for zero-CDN reliability, rendered with non-scaling-stroke and CSS crossfade swaps.
(() => {
  const SVG_NS = 'http://www.w3.org/2000/svg';

  const ICONS = {
    'copy': [
      ['rect', { width: '14', height: '14', x: '8', y: '8', rx: '2', ry: '2' }],
      ['path', { d: 'M4 16c-1.1 0-2-.9-2-2V4c0-1.1.9-2 2-2h10c1.1 0 2 .9 2 2' }],
    ],
    'check': [
      ['path', { d: 'M20 6 9 17l-5-5' }],
    ],
    'refresh-cw': [
      ['path', { d: 'M3 12a9 9 0 0 1 9-9 9.75 9.75 0 0 1 6.74 2.74L21 8' }],
      ['path', { d: 'M21 3v5h-5' }],
      ['path', { d: 'M21 12a9 9 0 0 1-9 9 9.75 9.75 0 0 1-6.74-2.74L3 16' }],
      ['path', { d: 'M8 16H3v5' }],
    ],
    'terminal': [
      ['path', { d: 'M12 19h8' }],
      ['path', { d: 'm4 17 6-6-6-6' }],
    ],
    'key-round': [
      ['path', { d: 'M2.586 17.414A2 2 0 0 0 2 18.828V21a1 1 0 0 0 1 1h3a1 1 0 0 0 1-1v-1a1 1 0 0 1 1-1h1a1 1 0 0 0 1-1v-1a1 1 0 0 1 1-1h.172a2 2 0 0 0 1.414-.586l.814-.814a6.5 6.5 0 1 0-4-4z' }],
      ['circle', { cx: '16.5', cy: '7.5', r: '.5', fill: 'currentColor' }],
    ],
    'plus': [
      ['path', { d: 'M5 12h14' }],
      ['path', { d: 'M12 5v14' }],
    ],
    'log-out': [
      ['path', { d: 'm16 17 5-5-5-5' }],
      ['path', { d: 'M21 12H9' }],
      ['path', { d: 'M9 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h4' }],
    ],
    'lock-open': [
      ['rect', { width: '18', height: '11', x: '3', y: '11', rx: '2', ry: '2' }],
      ['path', { d: 'M7 11V7a5 5 0 0 1 9.9-1' }],
    ],
    'x': [
      ['path', { d: 'M18 6 6 18' }],
      ['path', { d: 'm6 6 12 12' }],
    ],
    'clock': [
      ['circle', { cx: '12', cy: '12', r: '10' }],
      ['path', { d: 'M12 6v6l4 2' }],
    ],
    'ban': [
      ['circle', { cx: '12', cy: '12', r: '10' }],
      ['path', { d: 'M4.929 4.929 19.07 19.071' }],
    ],
    'rotate-ccw': [
      ['path', { d: 'M3 12a9 9 0 1 0 9-9 9.75 9.75 0 0 0-6.74 2.74L3 8' }],
      ['path', { d: 'M3 3v5h5' }],
    ],
    'trash': [
      ['path', { d: 'M10 11v6' }],
      ['path', { d: 'M14 11v6' }],
      ['path', { d: 'M19 6v14a2 2 0 0 1-2 2H7a2 2 0 0 1-2-2V6' }],
      ['path', { d: 'M3 6h18' }],
      ['path', { d: 'M8 6V4a2 2 0 0 1 2-2h4a2 2 0 0 1 2 2v2' }],
    ],
  };

  function createIcon(name, opts) {
    const o = opts || {};
    const size = o.size || 15;
    const stroke = o.strokeWidth || 1.75;
    const svg = document.createElementNS(SVG_NS, 'svg');
    svg.setAttribute('viewBox', '0 0 24 24');
    svg.setAttribute('width', String(size));
    svg.setAttribute('height', String(size));
    svg.setAttribute('fill', 'none');
    svg.setAttribute('stroke', 'currentColor');
    svg.setAttribute('stroke-width', String(stroke));
    svg.setAttribute('stroke-linecap', 'round');
    svg.setAttribute('stroke-linejoin', 'round');
    svg.setAttribute('aria-hidden', 'true');
    svg.setAttribute('class', o.className ? `icon ${o.className}` : 'icon');
    (ICONS[name] || []).forEach(([tag, attrs]) => {
      const node = document.createElementNS(SVG_NS, tag);
      Object.entries(attrs).forEach(([k, v]) => node.setAttribute(k, v));
      node.setAttribute('vector-effect', 'non-scaling-stroke');
      svg.appendChild(node);
    });
    return svg;
  }

  // Mounts both icons in one CSS grid cell for smooth blur+scale+opacity crossfade without layout shift.
  function createSwapIcon(defaultName, doneName, opts) {
    const wrap = document.createElement('span');
    wrap.className = 'icon-swap';
    const layerA = document.createElement('span');
    layerA.className = 'icon-layer icon-a';
    layerA.appendChild(createIcon(defaultName, opts));
    const layerB = document.createElement('span');
    layerB.className = 'icon-layer icon-b';
    layerB.appendChild(createIcon(doneName || 'check', opts));
    wrap.appendChild(layerA);
    wrap.appendChild(layerB);
    return wrap;
  }

  function triggerSwap(swapEl, hostEl, ms) {
    swapEl.classList.add('is-done');
    if (hostEl) hostEl.classList.add('copied');
    clearTimeout(swapEl._swapTimer);
    swapEl._swapTimer = setTimeout(() => {
      swapEl.classList.remove('is-done');
      if (hostEl) hostEl.classList.remove('copied');
    }, ms || 1200);
  }

  async function writeClipboard(text) {
    try {
      await navigator.clipboard.writeText(text);
    } catch {
      const ta = document.createElement('textarea');
      ta.value = text;
      ta.style.position = 'fixed';
      ta.style.opacity = '0';
      document.body.appendChild(ta);
      ta.select();
      document.execCommand('copy');
      document.body.removeChild(ta);
    }
  }

  window.LucideUI = {
    createIcon,
    createSwapIcon,
    triggerSwap,
    writeClipboard,
  };
})();

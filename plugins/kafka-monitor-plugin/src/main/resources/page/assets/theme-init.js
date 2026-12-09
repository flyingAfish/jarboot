(function () {
    'use strict';
    var params = new URLSearchParams(window.location.search);
    var theme = params.get('theme');
    var explicit = theme === 'dark' || theme === 'light';
    if (!explicit) {
        theme = window.matchMedia && window.matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light';
    }
    document.documentElement.setAttribute('data-theme', theme);
    window.__jarbootExplicitTheme = explicit;
})();

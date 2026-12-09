/*
 * 数据源衔接：
 * - 直接双击 file:// 预览时使用 mock-data.js；
 * - 由 Jarboot 插件页访问时，拉取 /api/jarboot/plugin-kafka/bootstrap，失败自动回退 mock。
 */
(function () {
    'use strict';

    var appLoaded = false;

    function loadApp() {
        if (appLoaded) {
            return;
        }
        appLoaded = true;
        var script = document.createElement('script');
        script.src = 'assets/app.js?v=20261209d';
        script.async = false;
        document.body.appendChild(script);
    }

    if (window.location.protocol === 'file:') {
        window.KAFKA_DATA_SOURCE = 'mock';
        loadApp();
        return;
    }

    var timer = window.setTimeout(loadApp, 6000);
    fetch('/api/jarboot/plugin-kafka/bootstrap', {
        method: 'GET',
        credentials: 'same-origin',
        headers: { Accept: 'application/json' }
    }).then(function (response) {
        if (!response.ok) {
            throw new Error('HTTP ' + response.status);
        }
        return response.json();
    }).then(function (body) {
        if (body && body.success && body.data) {
            window.KAFKA_MOCK_DATA = body.data;
            window.KAFKA_DATA_SOURCE = 'mysql';
            return;
        }
        throw new Error((body && body.msg) || 'bootstrap 返回为空');
    }).catch(function (error) {
        window.KAFKA_DATA_SOURCE = 'mock';
        console.warn('[kafka-monitor] 后端 bootstrap 不可用，使用 mock 数据：' + error.message);
    }).finally(function () {
        window.clearTimeout(timer);
        loadApp();
    });
})();


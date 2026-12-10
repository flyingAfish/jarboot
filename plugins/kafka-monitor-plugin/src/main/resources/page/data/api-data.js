/*
 * 数据源衔接：
 * - 只允许从 Jarboot 插件页访问，拉取 /api/jarboot/plugin-kafka/bootstrap；
 * - 后端不可用时进入 API 错误态，由页面显示重试和配置入口，不回退任何演示数据。
 */
(function () {
    'use strict';

    var appLoaded = false;

    function emptyApiData() {
        var now = new Date();
        var y = now.getFullYear();
        var m = ('0' + (now.getMonth() + 1)).slice(-2);
        var d = ('0' + now.getDate()).slice(-2);
        return {
            source: 'mysql',
            seedDate: y + '-' + m + '-' + d,
            dayEnd: now.getHours() * 60 + now.getMinutes() + 1,
            topics: [],
            nodes: { all: { label: '全部节点', long: '全部节点' } },
            nodeSplit: {},
            clusters: [],
            topicNamePool: [],
            groupNamePool: [],
            lagColors: []
        };
    }

    function loadApp() {
        if (appLoaded) {
            return;
        }
        appLoaded = true;
        var script = document.createElement('script');
        script.src = 'assets/app.js?v=20261210c';
        script.async = false;
        document.body.appendChild(script);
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
        /* HTTP 访问时后端不可用，仍进入 API 模式，由页面显示错误态和配置入口；
           不能回退到 mock，否则会把演示数据当成真实数据，且预览模式无法修改配置。 */
        window.KAFKA_MOCK_DATA = emptyApiData();
        window.KAFKA_DATA_SOURCE = 'mysql';
        console.warn('[kafka-monitor] 后端 bootstrap 不可用，进入错误态：' + error.message);
    }).finally(function () {
        window.clearTimeout(timer);
        loadApp();
    });
})();


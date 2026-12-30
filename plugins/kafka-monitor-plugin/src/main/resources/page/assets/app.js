/*
 * Kafka 监控插件前端脚本：纯原生 JS，不依赖构建。
 * 负责：时间窗口联动、节点（数据源）切换、单曲线切换、Topic 下钻、配置页交互。
 */
(function () {
    'use strict';

    var params = new URLSearchParams(window.location.search);

    /* ================= 基础数据（bootstrap 接口，页面不再加载 mock） ================= */
    var DATA = window.KAFKA_MOCK_DATA;
    if (!DATA) {
        document.body.innerHTML = '<main class="page"><article class="card"><h2>数据未加载</h2>'
            + '<p class="hint">后端未返回监控数据，请刷新页面或检查插件服务是否正常。</p></article></main>';
        return;
    }
    var DATA_SOURCE = DATA.source === 'mysql' ? 'MySQL · kafka_topic_minute' : '未连接';
    var API_MODE = DATA.source === 'mysql';
    /* 采集目录为空时后端 nodes 是空对象，这里补上兜底节点，避免页面读取 NODES.all.label 时抛错导致后续渲染中断 */
    DATA.nodes = DATA.nodes || {};
    if (!DATA.nodes.all) {
        DATA.nodes.all = { label: '全部节点', long: '全部节点', produce: 0, consume: 0 };
    }
    var API_CACHE = Object.create(null);
    var API_PENDING = Object.create(null);
    var API_ERROR = Object.create(null);
    var LAG_STATUS = null;

    /* 统一 HTML 转义：所有来自接口/配置的文本进入 innerHTML 前必须经过这里 */
    function esc(value) {
        return String(value === null || value === undefined ? '' : value)
            .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;').replace(/'/g, '&#39;');
    }

    var toastWrap = null;
    function notify(message, type) {
        if (!toastWrap) {
            toastWrap = document.createElement('div');
            toastWrap.className = 'toast-wrap';
            toastWrap.setAttribute('aria-live', 'polite');
            document.body.appendChild(toastWrap);
        }
        var item = document.createElement('div');
        item.className = 'toast' + (type === 'error' ? ' is-error' : '');
        item.textContent = String(message || '操作完成');
        toastWrap.appendChild(item);
        window.setTimeout(function () {
            if (item.parentNode) {
                item.parentNode.removeChild(item);
            }
        }, 4500);
    }

    function dayStartMs() {
        if (DATA.seedDate) {
            var parts = DATA.seedDate.split('-');
            return new Date(Number(parts[0]), Number(parts[1]) - 1, Number(parts[2])).getTime();
        }
        var today = new Date();
        today.setHours(0, 0, 0, 0);
        return today.getTime();
    }

    function epochForMinute(minute) {
        return dayStartMs() + minute * 60000;
    }

    function minuteOfDay(time) {
        var date = new Date(time);
        return date.getHours() * 60 + date.getMinutes();
    }

    function apiGet(path, onSuccess, onError) {
        fetch('/api/jarboot/plugin-kafka' + path, {
            method: 'GET',
            credentials: 'same-origin',
            headers: { Accept: 'application/json' }
        }).then(function (response) {
            if (!response.ok) {
                throw new Error('HTTP ' + response.status);
            }
            return response.json();
        }).then(function (body) {
            if (!body || !body.success || !body.data) {
                throw new Error((body && body.msg) || '接口返回为空');
            }
            onSuccess(body.data);
        }).catch(function (error) {
            console.warn('[kafka-monitor] ' + path + ' 请求失败：' + error.message);
            if (onError) {
                onError(error);
            }
        });
    }

    function apiSend(method, path, body, onSuccess, onError) {
        return fetch('/api/jarboot/plugin-kafka' + path, {
            method: method,
            credentials: 'same-origin',
            headers: { Accept: 'application/json', 'Content-Type': 'application/json' },
            body: body ? JSON.stringify(body) : undefined
        }).then(function (response) {
            return response.json().then(function (payload) {
                if (!response.ok || !payload.success) {
                    var error = new Error((payload && payload.msg) || ('HTTP ' + response.status));
                    error.code = payload && payload.errorCode;
                    throw error;
                }
                return payload.data;
            });
        }).then(onSuccess).catch(function (error) {
            // 4005：需要用户二次确认，交由调用方弹窗确认后重发，不再叠加一层错误提示
            if (error.code !== 4005) {
                notify('操作失败：' + error.message, 'error');
            }
            if (onError) {
                onError(error);
            }
        });
    }

    function reloadBootstrap(callback) {
        apiGet('/bootstrap', function (data) {
            DATA.clusters = data.clusters;
            DATA.nodes = data.nodes || {};
            if (!DATA.nodes.all) {
                DATA.nodes.all = { label: '全部节点', long: '全部节点', produce: 0, consume: 0 };
            }
            DATA.nodeSplit = data.nodeSplit;
            CLUSTERS = DATA.clusters;
            /* bootstrap 会随采集目录新增节点，必须同步刷新引用与节点下拉 */
            NODES = DATA.nodes;
            TOPICS = DATA.topics;
            NODE_SPLIT = DATA.nodeSplit;
            if (!NODES[nodeKey]) {
                nodeKey = 'all';
            }
            rebuildNodeSelects();
            if (!CLUSTERS.some(function (item) { return item.key === clusterKey; })) {
                var live = CLUSTERS.filter(function (item) { return item.live; })[0];
                clusterKey = live ? live.key : (CLUSTERS.length ? CLUSTERS[0].key : 'all');
            }
            if (callback) {
                callback();
            }
        });
    }

    function loadOverviewApi(callback, force) {
        if (!API_MODE) {
            return null;
        }
        var key = rangeKey + '|' + nodeKey;
        var cached = API_CACHE[key];
        if (force) {
            API_PENDING[key] = false;
            delete API_ERROR[key];
        } else if (cached) {
            return cached;
        } else if (API_ERROR[key]) {
            return null;
        }
        if (!API_PENDING[key]) {
            API_PENDING[key] = true;
            var range = RANGES[rangeKey];
            var from = epochForMinute(DAY_END - range.minutes);
            var to = epochForMinute(DAY_END);
            apiGet('/stats/overview?from=' + from + '&to=' + to + '&node=' + encodeURIComponent(nodeKey),
                function (data) {
                    API_CACHE[key] = data;
                    API_PENDING[key] = false;
                    delete API_ERROR[key];
                    markPageUpdated();
                    callback();
                }, function (error) {
                    API_PENDING[key] = false;
                    API_ERROR[key] = error && error.message ? error.message : '请求失败';
                    notify('监控概览加载失败：' + API_ERROR[key], 'error');
                    callback();
                });
        }
        return cached || null;
    }

    function loadTopicApi(topic, callback, force) {
        if (!API_MODE) {
            return null;
        }
        var key = 'topic|' + topic + '|' + rangeKey + '|' + nodeKey;
        var cached = API_CACHE[key];
        if (force) {
            API_PENDING[key] = false;
            delete API_ERROR[key];
        } else if (cached) {
            return cached;
        } else if (API_ERROR[key]) {
            return null;
        }
        if (!API_PENDING[key]) {
            API_PENDING[key] = true;
            var range = RANGES[rangeKey];
            var from = epochForMinute(DAY_END - range.minutes);
            var to = epochForMinute(DAY_END);
            apiGet('/stats/topics/' + encodeURIComponent(topic) + '?from=' + from + '&to=' + to
                + '&node=' + encodeURIComponent(nodeKey), function (data) {
                    API_CACHE[key] = data;
                    API_PENDING[key] = false;
                    delete API_ERROR[key];
                    markPageUpdated();
                    callback();
                }, function (error) {
                    API_PENDING[key] = false;
                    API_ERROR[key] = error && error.message ? error.message : '请求失败';
                    notify('Topic 明细加载失败：' + API_ERROR[key], 'error');
                    callback();
                });
        }
        return cached || null;
    }

    function loadConsumptionApi(clusterId, topic, group, live, callback) {
        if (!API_MODE) {
            return null;
        }
        var startSec = parseClock(consumptionRangeStart, 0);
        var endSec = parseClock(consumptionRangeEnd, 23 * 3600 + 59 * 60 + 59);
        if (endSec <= startSec) {
            endSec = Math.min(86399, startSec + 3600);
        }
        var base0 = live ? todayStartMs() : dayStartMs();
        var from = base0 + startSec * 1000;
        var to = base0 + endSec * 1000;
        var selected = consumptionPartitionKey !== 'all' ? consumptionPartitionKey : '';
        var key = 'consumption|' + clusterId + '|' + topic + '|' + group + '|' + startSec + '|' + endSec
            + '|' + (live ? 'live' : 'demo') + '|' + selected + '|' + (consumptionShowAll ? 'all' : 'top');
        if (API_CACHE[key]) {
            return API_CACHE[key];
        }
        if (API_PENDING[key]) {
            return null;
        }
        API_PENDING[key] = true;
        var base = '/admin/clusters/' + encodeURIComponent(clusterId) + '/consumption/' + encodeURIComponent(topic);
        apiGet(base + '/partitions?group=' + encodeURIComponent(group), function (partitions) {
            var trendPath = base + '/trend?group=' + encodeURIComponent(group)
                + '&from=' + from + '&to=' + to + '&topN=8'
                + '&showAll=' + (consumptionShowAll ? 'true' : 'false');
            if (selected) {
                trendPath += '&partitions=' + encodeURIComponent(selected);
            }
            apiGet(trendPath, function (trend) {
                API_CACHE[key] = { partitions: partitions, trend: trend };
                API_PENDING[key] = false;
                callback();
            }, function () {
                API_PENDING[key] = false;
            });
        }, function () {
            API_PENDING[key] = false;
        });
        return null;
    }

    function todayStartMs() {
        var today = new Date();
        today.setHours(0, 0, 0, 0);
        return today.getTime();
    }

    function windowFromApi(data) {
        var series = data.series || [];
        var byTime = {};
        series.forEach(function (point) { byTime[point.time] = point; });
        var from = Number(data.from || 0);
        var to = Number(data.to || 0);
        var times = [];
        if (from > 0 && to > from) {
            // P8：按分钟铺满时间轴，缺失分钟留 null，曲线在该处断开，不跨缺口直连
            for (var t = from; t < to; t += 60000) {
                times.push(t);
            }
        } else {
            times = series.map(function (point) { return point.time; });
        }
        var produce = [];
        var consume = [];
        var failed = [];
        var interval = [];
        var produceTotal = [];
        var consumeTotal = [];
        var produceSum = 0;
        var consumeSum = 0;
        times.forEach(function (time) {
            var point = byTime[time];
            var p = point ? Number(point.produced) : null;
            var c = point ? Number(point.consumed) : null;
            produce.push(p);
            consume.push(c);
            failed.push(point && point.failed !== undefined ? Number(point.failed) : null);
            interval.push(point && point.intervalSec ? Number(point.intervalSec) : 60);
            produceTotal.push(point && point.producedTotal !== undefined ? Number(point.producedTotal) : null);
            consumeTotal.push(point && point.consumedTotal !== undefined ? Number(point.consumedTotal) : null);
            if (p !== null && isFinite(p)) {
                produceSum += p;
            }
            if (c !== null && isFinite(c)) {
                consumeSum += c;
            }
        });
        return {
            start: times.length ? minuteOfDay(times[0]) : 0,
            step: 1,
            stepSec: 60,
            produce: produce,
            consume: consume,
            failed: failed,
            interval: interval,
            produceTotal: produceTotal,
            consumeTotal: consumeTotal,
            produceSum: produceSum,
            consumeSum: consumeSum,
            labels: times.map(function (time) { return clockAt(minuteOfDay(time)); })
        };
    }

    function pointCount(win) {
        return win.produce.filter(function (value) {
            return value !== null && value !== undefined && isFinite(value);
        }).length;
    }

    var DAY_END = DATA.dayEnd; // 当前时间 14:34，单位分钟

    var TOPICS = DATA.topics;

    /* 两台机器同一消费者组：分区由 Kafka 自动再均衡，消费量按实测占比拆分 */
    var NODES = DATA.nodes;

    /* 每个 Topic 在两台机器之间的示例消费量权重（不推断分区归属） */
    var NODE_SPLIT = DATA.nodeSplit;

    /* 节点下拉按 bootstrap 实际返回的节点重建（采集目录新增的机器不会硬编码在页面里） */
    function rebuildNodeSelects() {
        var keys = Object.keys(NODES);
        keys.sort(function (a, b) {
            if (a === 'all') {
                return -1;
            }
            if (b === 'all') {
                return 1;
            }
            return 0;
        });
        var html = keys.map(function (key) {
            var node = NODES[key] || {};
            var label = key === 'all' ? (node.label || '全部节点') : (node.long || node.label || key);
            return '<option value="' + esc(key) + '">' + esc(label) + '</option>';
        }).join('');
        Array.prototype.forEach.call(document.querySelectorAll('[data-node-select]'), function (select) {
            select.innerHTML = html;
            select.value = NODES[nodeKey] ? nodeKey : 'all';
        });
    }

    rebuildNodeSelects();

    var RANGES = {
        hour: { key: 'hour', label: '近 1 小时', minutes: 60 },
        six: { key: 'six', label: '近 6 小时', minutes: 360 },
        today: { key: 'today', label: '今日', minutes: DAY_END }
    };

    var rangeKey = 'hour';
    var seriesMode = params.get('series') === 'consume' ? 'consume' : 'produce';
    var topicKey = params.get('topic') || (TOPICS.length ? TOPICS[0].key : '');
    if (TOPICS.length && !TOPICS.some(function (item) { return item.key === topicKey; })) {
        topicKey = TOPICS[0].key;
    }
    var nodeKey = params.get('node') || 'all';
    if (!NODES[nodeKey]) {
        nodeKey = 'all';
    }

    function topicMeta() {
        return TOPICS.filter(function (item) { return item.key === topicKey; })[0];
    }

    function produceFactor(node) {
        return node === 'all' ? 1 : NODES[node].produce;
    }

    function consumeShare(topic, node) {
        if (node === 'all') {
            return 1;
        }
        var split = NODE_SPLIT[topic];
        /* bootstrap 里会出现没有节点拆分数据的 Topic（例如只有文件源、没有分区归属），按 0 处理避免整页报错 */
        if (!split || !split.length) {
            return 0;
        }
        var total = split[0] + split[1];
        if (!total) {
            return 0;
        }
        if (node !== 'node-1' && node !== 'node-2') {
            return 0;
        }
        return (node === 'node-1' ? split[0] : split[1]) / total;
    }

    function aggregateConsumeShare(node) {
        if (node === 'all') {
            return 1;
        }
        return TOPICS.reduce(function (sum, topic) {
            return sum + topic.share * consumeShare(topic.key, node);
        }, 0);
    }

    /* ================= 数据生成（模拟分钟级入库结果） ================= */
    function baseMinute(minute) {
        if (minute < 0) {
            return 0;
        }
        return 1380
            + 380 * Math.sin(minute / 97 + 0.6)
            + 160 * Math.sin(minute / 19 + 1.1)
            + 70 * Math.sin(minute / 5.3 + 2.0);
    }

    function minuteProduce(minute, share) {
        return Math.max(0, Math.round(baseMinute(minute) * share));
    }

    function minuteConsume(minute, share) {
        return Math.max(0, Math.round(baseMinute(minute - 1) * share * 0.985));
    }

    function pad(value) {
        return value < 10 ? '0' + value : String(value);
    }

    function clockAt(value) {
        var total = Math.round(value);
        var hour = Math.floor(total / 60) % 24;
        var minute = ((total % 60) + 60) % 60;
        return pad(hour) + ':' + pad(minute);
    }

    function clockSecondsText(ms) {
        if (!ms) {
            return '—';
        }
        var date = new Date(ms);
        return pad(date.getHours()) + ':' + pad(date.getMinutes()) + ':' + pad(date.getSeconds());
    }

    function dateTimeText(ms) {
        if (!ms) {
            return '—';
        }
        var date = new Date(ms);
        return pad(date.getMonth() + 1) + '-' + pad(date.getDate()) + ' '
            + pad(date.getHours()) + ':' + pad(date.getMinutes()) + ':' + pad(date.getSeconds());
    }

    function fmt(value) {
        return Math.round(value).toLocaleString('en-US');
    }

    function fmt1(value) {
        // 速率统一一位；低于 1 条/秒时保留两位，避免 0.04 被显示成 0.0
        var abs = Math.abs(Number(value) || 0);
        return abs > 0 && abs < 1 ? Number(value).toFixed(2) : Number(value).toFixed(1);
    }

    function trimZeros(value) {
        return String(Number(Number(value).toFixed(2)));
    }

    function buildWindow(range, share, node, topic) {
        var start = DAY_END - range.minutes;
        var buckets = range.minutes; // 每分钟一个采样点
        var pFactor = produceFactor(node);
        var cFactor = node === 'all'
            ? 1
            : (topic ? consumeShare(topic, node) : aggregateConsumeShare(node));
        var produce = new Array(buckets).fill(0);
        var consume = new Array(buckets).fill(0);

        for (var minute = start; minute < DAY_END; minute++) {
            var index = minute - start;
            produce[index] += Math.round(minuteProduce(minute, share) * pFactor);
            consume[index] += Math.round(minuteConsume(minute, share) * cFactor);
        }

        var labels = [];
        for (var i = 0; i < buckets; i++) {
            labels.push(clockAt(start + i + 1));
        }

        return {
            start: start,
            step: 1,
            stepSec: 60,
            produce: produce,
            consume: consume,
            produceSum: produce.reduce(function (a, b) { return a + b; }, 0),
            consumeSum: consume.reduce(function (a, b) { return a + b; }, 0),
            labels: labels
        };
    }

    function windowSum(share, endMinute, minutes, factor) {
        var total = 0;
        for (var minute = endMinute - minutes; minute < endMinute; minute++) {
            if (minute >= 0) {
                total += Math.round(minuteProduce(minute, share) * factor);
            }
        }
        return total;
    }

    function niceScale(maxValue) {
        // P8：低流量 Topic 只有 0.0x 条/秒，坐标轴不再固定从 0–4 起步，按数据自适应
        var target = Math.max(maxValue * 1.18, 0.1);
        var steps = [0.02, 0.05, 0.1, 0.2, 0.5, 1, 2, 5, 10, 20, 25, 50, 100, 200, 500, 1000];
        var step = steps[steps.length - 1];
        for (var i = 0; i < steps.length; i++) {
            if (target / steps[i] <= 4.2) {
                step = steps[i];
                break;
            }
        }
        return { maxY: Math.ceil(target / step) * step, step: step };
    }

    function hintText() {
        return '每分钟一个采样点 · 速率 = 该分钟增量 ÷ 60 秒';
    }

    /* ================= 曲线渲染 ================= */
    function smoothPath(points) {
        var d = 'M ' + points[0].x + ' ' + points[0].y;
        for (var i = 0; i < points.length - 1; i++) {
            var p0 = points[i - 1] || points[i];
            var p1 = points[i];
            var p2 = points[i + 1];
            var p3 = points[i + 2] || p2;
            d += ' C '
                + (p1.x + (p2.x - p0.x) / 6).toFixed(2) + ' ' + (p1.y + (p2.y - p0.y) / 6).toFixed(2) + ', '
                + (p2.x - (p3.x - p1.x) / 6).toFixed(2) + ' ' + (p2.y - (p3.y - p1.y) / 6).toFixed(2) + ', '
                + p2.x.toFixed(2) + ' ' + p2.y.toFixed(2);
        }
        return d;
    }

    /* P10：曲线悬停——圆点与提示框跟随鼠标所在的分钟 */
    function bindChartHover(element, ctx) {
        var svgEl = element.querySelector('svg');
        var hit = element.querySelector('.hv-hit');
        var layer = element.querySelector('.chart-hover');
        if (!svgEl || !hit || !layer) {
            return;
        }
        var line = layer.querySelector('.hv-line');
        var dot = layer.querySelector('.hv-dot');
        var tip = layer.querySelector('.hv-tip');
        var tipBg = tip.querySelector('.hv-tip-bg');
        var tipTime = tip.querySelector('.hv-time');
        var tipVal = tip.querySelector('.hv-val');
        var tipW = 132;
        var tipH = 42;
        var stepX = ctx.plotW / (ctx.count - 1);

        function hide() {
            layer.setAttribute('visibility', 'hidden');
            layer.setAttribute('opacity', '0');
        }

        function move(event) {
            var rect = svgEl.getBoundingClientRect();
            if (!rect.width) {
                return;
            }
            var vx = (event.clientX - rect.left) * (ctx.W / rect.width);
            var index = Math.round((vx - ctx.pad.left) / stepX);
            index = Math.max(0, Math.min(ctx.count - 1, index));
            var raw = ctx.rates[index];
            if (raw === null || raw === undefined || !isFinite(raw)) {
                hide();
                return;
            }
            var rate = Number(raw);
            var x = ctx.px(index);
            var y = ctx.py(rate);
            line.setAttribute('x1', x);
            line.setAttribute('x2', x);
            line.setAttribute('y1', y + 8);
            line.setAttribute('y2', ctx.pad.top + ctx.plotH);
            dot.setAttribute('cx', x);
            dot.setAttribute('cy', y);

            var tipX = Math.min(Math.max(x - tipW / 2, ctx.pad.left), ctx.W - ctx.pad.right - tipW);
            var tipY = Math.max(4, y - tipH - 16);
            tipBg.setAttribute('x', tipX);
            tipBg.setAttribute('y', tipY);
            tipTime.setAttribute('x', tipX + 12);
            tipTime.setAttribute('y', tipY + 17);
            tipTime.textContent = ctx.labels[index];
            tipVal.setAttribute('x', tipX + 12);
            tipVal.setAttribute('y', tipY + 33);
            tipVal.textContent = fmt1(rate) + ' 条/秒';

            layer.setAttribute('visibility', 'visible');
            layer.setAttribute('opacity', '1');
        }

        hit.addEventListener('mousemove', move);
        hit.addEventListener('mouseenter', move);
        hit.addEventListener('mouseleave', hide);
    }

    function renderChart(element, rates, labels, suffix, colorA, colorB) {
        if (!element) {
            return;
        }
        var W = 1000;
        var H = 300;
        var pad = { left: 46, right: 18, top: 20, bottom: 30 };
        var plotW = W - pad.left - pad.right;
        var plotH = H - pad.top - pad.bottom;
        var baseline = pad.top + plotH;
        var count = rates.length;

        function finite(value) {
            return value !== null && value !== undefined && isFinite(value);
        }

        var values = [];
        rates.forEach(function (value) {
            if (finite(value)) {
                values.push(Number(value));
            }
        });
        if (!values.length || count < 2) {
            element.innerHTML = '<div class="chart-empty">该时间范围没有采集数据</div>';
            return;
        }
        var maxRate = Math.max.apply(null, values);
        var scale = niceScale(maxRate);

        function px(index) {
            return pad.left + index * plotW / (count - 1);
        }

        function py(value) {
            return pad.top + (1 - value / scale.maxY) * plotH;
        }

        // P8：null 表示该分钟没有数据，按连续段分别画线，缺口处不直连
        var segments = [];
        var current = [];
        for (var i = 0; i < count; i++) {
            if (finite(rates[i])) {
                current.push({ x: px(i), y: py(Number(rates[i])) });
            } else if (current.length) {
                segments.push(current);
                current = [];
            }
        }
        if (current.length) {
            segments.push(current);
        }

        var svg = [];
        svg.push('<svg viewBox="0 0 ' + W + ' ' + H + '" role="img" aria-label="速率曲线">');
        svg.push('<defs>');
        svg.push('<linearGradient id="area-' + suffix + '" x1="0" y1="0" x2="0" y2="1">'
            + '<stop offset="0%" stop-color="' + colorA + '" stop-opacity="0.32"/>'
            + '<stop offset="60%" stop-color="' + colorA + '" stop-opacity="0.08"/>'
            + '<stop offset="100%" stop-color="' + colorA + '" stop-opacity="0"/>'
            + '</linearGradient>');
        svg.push('<linearGradient id="line-' + suffix + '" x1="0" y1="0" x2="1" y2="0">'
            + '<stop offset="0%" stop-color="' + colorA + '"/>'
            + '<stop offset="100%" stop-color="' + colorB + '"/>'
            + '</linearGradient>');
        svg.push('</defs>');

        for (var value = 0; value <= scale.maxY + 0.001; value += scale.step) {
            var gridY = py(value);
            svg.push('<line x1="' + pad.left + '" y1="' + gridY + '" x2="' + (W - pad.right) + '" y2="' + gridY
                + '" stroke="var(--jb-chart-grid)" stroke-width="1" stroke-dasharray="3 5"/>');
            svg.push('<text x="' + (pad.left - 12) + '" y="' + (gridY + 4)
                + '" text-anchor="end" font-size="10.5" fill="var(--jb-text-3)" font-family="var(--jb-mono)">'
                + (scale.step < 1 ? trimZeros(value) : Math.round(value)) + '</text>');
        }

        var labelStep = Math.max(1, Math.ceil(count / 6));
        for (var t = 0; t < count; t += labelStep) {
            svg.push('<text x="' + px(t) + '" y="' + (H - 6)
                + '" text-anchor="middle" font-size="10.5" fill="var(--jb-text-3)" font-family="var(--jb-mono)">'
                + labels[t] + '</text>');
        }
        if ((count - 1) % labelStep !== 0) {
            svg.push('<text x="' + (px(count - 1) - 2) + '" y="' + (H - 6)
                + '" text-anchor="end" font-size="10.5" fill="var(--jb-text-3)" font-family="var(--jb-mono)">'
                + labels[count - 1] + '</text>');
        }

        if (segments.length === 1 && segments[0].length > 1) {
            var only = segments[0];
            var areaLine = smoothPath(only);
            var area = areaLine
                + ' L ' + only[only.length - 1].x.toFixed(2) + ' ' + baseline
                + ' L ' + only[0].x.toFixed(2) + ' ' + baseline + ' Z';
            svg.push('<path d="' + area + '" fill="url(#area-' + suffix + ')"/>');
        }
        segments.forEach(function (segment) {
            if (segment.length === 1) {
                svg.push('<circle cx="' + segment[0].x.toFixed(2) + '" cy="' + segment[0].y.toFixed(2)
                    + '" r="3" fill="' + colorA + '"/>');
            } else {
                svg.push('<path d="' + smoothPath(segment) + '" fill="none" stroke="url(#line-' + suffix + ')"'
                    + ' stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round"/>');
            }
        });

        var lastIndex = 0;
        for (var index = 0; index < count; index++) {
            if (finite(rates[index])) {
                lastIndex = index;
            }
        }

        // 悬停层：默认隐藏，鼠标进入绘图区后显示对应分钟的圆点与速率
        svg.push('<g class="chart-hover" pointer-events="none" visibility="hidden" opacity="0">');
        svg.push('<line class="hv-line" x1="0" y1="0" x2="0" y2="0" stroke="' + colorA
            + '" stroke-width="1.2" stroke-dasharray="4 4" opacity="0.75"/>');
        svg.push('<circle class="hv-dot" cx="0" cy="0" r="4.6" fill="var(--jb-panel)" stroke="' + colorA
            + '" stroke-width="2.4"/>');
        svg.push('<g class="hv-tip">');
        svg.push('<rect class="hv-tip-bg" x="0" y="0" width="132" height="42" rx="8"'
            + ' fill="var(--jb-panel)" stroke="var(--jb-line)"/>');
        svg.push('<text class="hv-time" x="12" y="17" font-size="10.5" fill="var(--jb-text-3)"'
            + ' font-family="var(--jb-mono)"></text>');
        svg.push('<text class="hv-val" x="12" y="33" font-size="12" fill="var(--jb-text)"'
            + ' font-family="var(--jb-mono)" font-weight="600"></text>');
        svg.push('</g></g>');
        svg.push('<rect class="hv-hit" x="' + pad.left + '" y="' + pad.top + '" width="' + plotW
            + '" height="' + plotH + '" fill="transparent" style="cursor:crosshair"/>');

        var lastX = px(lastIndex);
        var lastY = py(Number(rates[lastIndex]));
        svg.push('<circle cx="' + lastX + '" cy="' + lastY + '" r="7" fill="' + colorA + '" opacity="0.16"/>');
        svg.push('<circle cx="' + lastX + '" cy="' + lastY + '" r="3.4" fill="' + colorA + '"'
            + ' stroke="var(--jb-panel)" stroke-width="1.6"/>');

        svg.push('</svg>');
        element.innerHTML = svg.join('');
        bindChartHover(element, {
            W: W, pad: pad, plotW: plotW, plotH: plotH, count: count,
            rates: rates, labels: labels, px: px, py: py
        });
    }

    /* ================= KPI ================= */
    var ICONS = {
        up: '<path d="M12 19V5"/><path d="M6 11l6-6 6 6"/>',
        down: '<path d="M12 5v14"/><path d="M6 13l6 6 6-6"/>',
        activity: '<path d="M4 17l5-6 4 3 7-8"/>',
        delay: '<path d="M12 8v5l3 2"/><circle cx="12" cy="12" r="8"/>',
        panel: '<path d="M4 6h16v12H4z"/><path d="M8 10h8"/><path d="M8 14h5"/>',
        server: '<rect x="3" y="4" width="18" height="7" rx="2"/><rect x="3" y="13" width="18" height="7" rx="2"/><path d="M7 7.5h.01"/><path d="M7 16.5h.01"/>',
        topic: '<path d="M4 7h16"/><path d="M4 12h10"/><path d="M4 17h13"/>',
        layers: '<path d="M12 3l9 5-9 5-9-5 9-5z"/><path d="M3 13l9 5 9-5"/>',
        group: '<circle cx="9" cy="9" r="3"/><path d="M3 20c0-3.3 2.7-6 6-6s6 2.7 6 6"/><circle cx="17" cy="10" r="2.4"/><path d="M16 15.4c2.7.3 5 2.4 5 5.1"/>'
    };

    function kpiCard(icon, label, valueHtml, subHtml, accent) {
        return '<article class="kpi' + (accent ? ' is-accent' : '') + '">'
            + '<div class="kpi-top">'
            + '<span class="kpi-ico"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9"'
            + ' stroke-linecap="round" stroke-linejoin="round">' + ICONS[icon] + '</svg></span>'
            + '<span class="kpi-label">' + label + '</span>'
            + '</div>'
            + '<div class="kpi-value' + (accent ? ' gradient' : '') + '">' + valueHtml + '</div>'
            + '<div class="kpi-sub">' + subHtml + '</div>'
            + '</article>';
    }

    function renderKpis(container, topic, apiKpis, apiWindow) {
        if (!container) {
            return;
        }
        var range = RANGES[rangeKey];
        var share = topic ? topic.share : 1;
        var win = apiWindow || buildWindow(range, share, nodeKey, topic ? topic.key : null);
        function finiteRate(value) {
            return value !== null && value !== undefined && isFinite(value) ? Number(value) / win.stepSec : null;
        }
        var rateSeries = win.produce.map(finiteRate);
        var rateValues = rateSeries.filter(function (value) { return value !== null; });
        var lastRate = rateValues.length ? rateValues[rateValues.length - 1] : 0;
        var peakRate = rateValues.length ? Math.max.apply(null, rateValues) : 0;
        // 口径统一：主值用窗口均速，副文案保留当前与峰值
        var rateNow = apiKpis && typeof apiKpis.produceRateNow === 'number'
            ? apiKpis.produceRateNow : lastRate;
        var rateMean = apiKpis && typeof apiKpis.produceRateAvg === 'number'
            ? apiKpis.produceRateAvg : (win.produceSum / (range.minutes * 60));
        var ratePeak = peakRate;
        var fail = apiKpis
            ? apiKpis.failed
            : (topic
                ? Math.round(topic.failDay * range.minutes / DAY_END * consumeShare(topic.key, nodeKey))
                : Math.round(26 * range.minutes / DAY_END * aggregateConsumeShare(nodeKey)));

        var deltaHtml;
        if (win.start === 0) {
            deltaHtml = '00:00 起累计 · ' + range.minutes + ' 分钟';
        } else if (apiKpis) {
            if (apiKpis.prevHasData && Number(apiKpis.prevProduced) > 0) {
                var apiPrev = Number(apiKpis.prevProduced);
                var apiPct = (win.produceSum - apiPrev) / apiPrev * 100;
                var apiCls = apiPct >= 0 ? 'up' : 'down';
                deltaHtml = '<span class="' + apiCls + '">' + (apiPct >= 0 ? '+' : '') + apiPct.toFixed(1)
                    + '%</span> 较上一窗口（' + fmt(apiPrev) + ' 条）';
            } else {
                deltaHtml = '上一窗口无数据';
            }
        } else {
            var prev = windowSum(share, win.start, range.minutes, produceFactor(nodeKey));
            var pct = prev > 0 ? (win.produceSum - prev) / prev * 100 : 0;
            var cls = pct >= 0 ? 'up' : 'down';
            deltaHtml = '<span class="' + cls + '">' + (pct >= 0 ? '+' : '') + pct.toFixed(1) + '%</span> 较上一窗口';
        }

        var demoNode = nodeKey === 'node-1' || nodeKey === 'node-2';
        var cards = [
            kpiCard('up', '生产成功（' + range.label + '）',
                fmt(win.produceSum) + '<span class="unit">条</span>', deltaHtml),
            kpiCard('down', '消费成功（' + range.label + '）',
                fmt(win.consumeSum) + '<span class="unit">条</span>',
                topic
                    ? (nodeKey === 'all' || !demoNode
                        ? '落后生产 <span class="warn">' + fmt(win.produceSum - win.consumeSum) + '</span> 条'
                        : '占全局 <b>' + (consumeShare(topic.key, nodeKey) * 100).toFixed(1) + '%</b> · 消费 '
                            + fmt(win.consumeSum) + ' 条')
                    : (nodeKey === 'all' || !demoNode
                        ? '落后生产 <span class="warn">' + fmt(win.produceSum - win.consumeSum) + '</span> 条'
                        : '占全部节点 <b>' + (aggregateConsumeShare(nodeKey) * 100).toFixed(1) + '%</b>')),
            kpiCard('activity', '生产速率（窗口均速）',
                fmt1(rateMean) + '<span class="unit">条/秒</span>',
                '当前 <b>' + fmt1(rateNow) + '</b> · 峰值 <b>' + fmt1(ratePeak) + '</b>', true)
        ];

        if (topic) {
            if (nodeKey === 'all' || !demoNode) {
                cards.push(kpiCard('delay', '消费延迟',
                    fmt(win.produceSum - win.consumeSum) + '<span class="unit">条</span>',
                    '失败 <span class="' + (fail ? 'warn' : 'ok') + '">' + fail + '</span> 条 · 窗口生产-消费'));
            } else {
                cards.push(kpiCard('delay', '消费占比',
                    (consumeShare(topic.key, nodeKey) * 100).toFixed(1) + '<span class="unit">%</span>',
                    '消费 <b>' + fmt(win.consumeSum) + '</b> 条 · 不推断分区归属'));
            }
        } else {
            var src = SOURCE_SUMMARY;
            var srcValue;
            var srcSub;
            if (!API_MODE) {
                srcValue = '<span class="ok">正常</span>';
                srcSub = '4 个目录监听中 · 延迟 <span class="warn">16 秒</span>';
            } else if (!src || !Number(src.total)) {
                srcValue = '<span class="off">未配置</span>';
                srcSub = '还没有监控目录，去「采集配置」添加';
            } else if (Number(src.error)) {
                srcValue = '<span class="warn">' + Number(src.error) + ' 个异常</span>';
                srcSub = Number(src.active) + ' / ' + Number(src.total) + ' 个目录监听中';
            } else {
                var delay = Number(src.delaySeconds);
                srcValue = '<span class="ok">正常</span>';
                srcSub = Number(src.active) + ' 个目录监听中 · 延迟 '
                    + (delay < 0 ? '<span class="off">—</span>'
                        : '<span class="' + (delay > 180 ? 'warn' : 'ok') + '">' + delayText(delay) + '</span>');
            }
            cards.push(kpiCard('panel', '采集状态', srcValue, srcSub));
        }

        container.innerHTML = cards.join('');
    }

    /* ================= 公共渲染 ================= */
    var viewOverview = document.getElementById('view-overview');
    var viewConfig = document.getElementById('view-config');
    var viewTopic = document.getElementById('view-topic');
    var viewAdmin = document.getElementById('view-admin');
    var chartEl = document.getElementById('chart');
    var chartTopicEl = document.getElementById('chart-topic');

    function seriesColors() {
        return seriesMode === 'produce'
            ? ['#7c5cff', '#34d3ff']
            : ['#2ec9e0', '#4be3b0'];
    }

    function setStats(scope, rates) {
        if (!scope) {
            return;
        }
        var values = rates.filter(function (value) {
            return value !== null && value !== undefined && isFinite(value);
        });
        var map = { current: null, mean: null, peak: null };
        if (values.length) {
            map.current = values[values.length - 1];
            map.mean = values.reduce(function (a, b) { return a + b; }, 0) / values.length;
            map.peak = Math.max.apply(null, values);
        }
        Array.prototype.forEach.call(scope.querySelectorAll('[data-stat]'), function (el) {
            var value = map[el.getAttribute('data-stat')];
            el.textContent = value === null ? '—' : fmt1(value);
        });
    }

    function sparkline(seed, danger) {
        var width = 92;
        var height = 26;
        var count = 24;
        var values = [];
        for (var i = 0; i < count; i++) {
            values.push(Math.min(1, Math.max(0.08, 0.5
                + 0.24 * Math.sin(i / 3.1 + seed)
                + 0.14 * Math.sin(i / 1.4 + seed * 2)
                + 0.07 * Math.sin(i * 1.9 + seed))));
        }
        var points = values.map(function (value, index) {
            return { x: index * width / (count - 1), y: height - 3 - value * (height - 6) };
        });
        var color = danger ? 'var(--jb-danger)' : 'var(--jb-brand-2)';
        return '<svg viewBox="0 0 ' + width + ' ' + height + '" preserveAspectRatio="none">'
            + '<path d="' + smoothPath(points) + '" fill="none" stroke="' + color + '" stroke-width="1.6"'
            + ' stroke-linecap="round" opacity="' + (danger ? '0.9' : '0.75') + '"/></svg>';
    }

    function initials(name) {
        if (name.indexOf('__') === 0) {
            return 'CO';
        }
        var parts = name.split('-');
        return parts.length > 1
            ? (parts[0].charAt(0) + parts[1].charAt(0)).toUpperCase()
            : name.slice(0, 2).toUpperCase();
    }

    /* ================= 概览 ================= */
    var overviewFailOnly = false;

    function applyOverviewFailFilter() {
        var rows = document.querySelectorAll('#topic-body tr[data-fail]');
        Array.prototype.forEach.call(rows, function (row) {
            var fail = Number(row.getAttribute('data-fail')) || 0;
            row.hidden = overviewFailOnly && fail <= 0;
        });
    }

    function renderDelayBanner(api) {
        var el = document.getElementById('data-delay-banner');
        if (!el) {
            return;
        }
        var last = api && api.kpis ? Number(api.kpis.lastIngestAt || 0) : 0;
        if (!API_MODE || !last) {
            el.hidden = true;
            return;
        }
        var minutes = Math.floor((Date.now() - last) / 60000);
        if (minutes < 3) {
            el.hidden = true;
            return;
        }
        var level = minutes >= 15 ? ' danger' : '';
        el.className = 'data-delay-banner' + level;
        el.innerHTML = '<b>数据延迟 ' + minutes + ' 分钟</b>'
            + '<span>最新入库 ' + clockFromEpoch(last) + '。超过 15 分钟请检查采集目录、扫描线程与文件是否仍在追加。</span>';
        el.hidden = false;
    }

    /* 监控页统一加载/错误态：接口模式下绝不回退到演示数据 */
    function renderApiPlaceholder(kind, stateId, key, retry) {
        var el = document.getElementById(stateId);
        if (!el) {
            return;
        }
        var loading = !!API_PENDING[key];
        var error = API_ERROR[key];
        el.className = 'api-state' + (!loading && error ? ' is-error' : '');
        if (loading) {
            el.innerHTML = '<strong>正在加载</strong><span class="detail">正在读取 '
                + (kind === 'topic' ? 'Topic 明细' : '监控概览') + '…</span>';
        } else {
            el.innerHTML = '<strong>数据加载失败</strong><span class="detail">'
                + esc(error || '接口未返回数据') + '</span><button class="btn ghost sm" type="button">重试</button>';
            var button = el.querySelector('button');
            if (button) {
                button.addEventListener('click', retry);
            }
        }
        el.hidden = false;
        if (kind === 'overview') {
            document.getElementById('kpis-overview').innerHTML = '';
            document.getElementById('topic-body').innerHTML = '<tr><td colspan="8" class="muted">'
                + (loading ? '数据加载中…' : '数据加载失败') + '</td></tr>';
            document.getElementById('chart').innerHTML = '';
            ['overview-topic-count', 'overview-total-count'].forEach(function (id) {
                var count = document.getElementById(id);
                if (count) {
                    count.textContent = '—';
                }
            });
            Array.prototype.forEach.call(viewOverview.querySelectorAll('[data-total]'), function (el) {
                el.textContent = '—';
            });
        } else {
            document.getElementById('kpis-topic').innerHTML = '';
            document.getElementById('topic-rows').innerHTML = '<tr><td colspan="9" class="muted">'
                + (loading ? '数据加载中…' : '数据加载失败') + '</td></tr>';
            document.getElementById('chart-topic').innerHTML = '';
        }
    }

    function clearApiPlaceholder(stateId) {
        var el = document.getElementById(stateId);
        if (el) {
            el.hidden = true;
            el.innerHTML = '';
        }
    }

    function renderOverview(force) {
        var range = RANGES[rangeKey];
        var api = loadOverviewApi(function () {
            renderOverview();
        }, force);
        if (API_MODE && !api) {
            renderApiPlaceholder('overview', 'state-overview', rangeKey + '|' + nodeKey, function () {
                renderOverview(true);
            });
            return;
        }
        clearApiPlaceholder('state-overview');
        var win = api ? windowFromApi(api) : buildWindow(range, 1, nodeKey, null);
        var rates = (seriesMode === 'produce' ? win.produce : win.consume).map(function (value) {
            return value === null || value === undefined ? null : value / win.stepSec;
        });
        var colors = seriesColors();

        renderKpis(document.getElementById('kpis-overview'), null, api ? api.kpis : null, win);
        renderDelayBanner(api);
        renderHeroTime(api);
        renderChart(chartEl, rates, win.labels, 'overview', colors[0], colors[1]);
        setStats(viewOverview, rates);

        var hint = document.getElementById('window-hint');
        if (hint) {
            hint.textContent = '统计窗口 ' + clockAt(win.start) + ' – ' + clockAt(DAY_END)
                + ' · ' + pointCount(win) + ' 个采样点 · ' + NODES[nodeKey].label;
        }
        var note = document.getElementById('note-overview');
        if (note) {
            note.innerHTML = '数据源：<b>' + esc(DATA_SOURCE) + '</b> · 视角 <b>' + esc(NODES[nodeKey].label)
                + '</b> · 入库时间 ' + (api && api.kpis.lastIngestAt ? clockSeconds(api.kpis.lastIngestAt) : '—');
        }
        var chartHint = document.getElementById('chart-hint-overview');
        if (chartHint) {
            chartHint.textContent = hintText();
        }

        var body = document.getElementById('topic-body');
        var rows;
        if (api) {
            rows = (api.topics || []).map(function (item) {
                var meta = topicMetaByName(item.topic);
                return renderTopicRow(item.topic, meta ? meta.parts : '—', item.produced, item.consumed,
                    item.produceRate, item.consumeRate, item.failed, clockFromEpoch(api.kpis.lastIngestAt));
            });
        } else {
            var allWin = buildWindow(range, 1, 'all', null);
            rows = TOPICS.map(function (topic) {
                var produce = Math.round(allWin.produceSum * topic.share * produceFactor(nodeKey));
                var consume = Math.round(allWin.consumeSum * topic.share * consumeShare(topic.key, nodeKey));
                var fail = Math.round(topic.failDay * range.minutes / DAY_END * consumeShare(topic.key, nodeKey));
                return renderTopicRow(topic.key, topic.parts, produce, consume,
                    produce / (range.minutes * 60), consume / (range.minutes * 60), fail, '—');
            });
        }
        body.innerHTML = rows.join('');
        var topicCount = api ? (api.topics || []).length : TOPICS.length;
        ['overview-topic-count', 'overview-total-count'].forEach(function (id) {
            var count = document.getElementById(id);
            if (count) {
                count.textContent = String(topicCount);
            }
        });
        applyOverviewFailFilter();

        var totals = api ? {
            produce: fmt(api.kpis.produced),
            consume: fmt(api.kpis.consumed),
            prate: fmt1(typeof api.kpis.produceRateAvg === 'number' ? api.kpis.produceRateAvg : api.kpis.produceRate),
            crate: fmt1(typeof api.kpis.consumeRateAvg === 'number' ? api.kpis.consumeRateAvg : api.kpis.consumeRate),
            fail: String(api.kpis.failed)
        } : {
            produce: fmt(win.produceSum),
            consume: fmt(win.consumeSum),
            prate: fmt1(win.produceSum / (range.minutes * 60)),
            crate: fmt1(win.consumeSum / (range.minutes * 60)),
            fail: String(Math.round(26 * range.minutes / DAY_END * aggregateConsumeShare(nodeKey)))
        };
        Array.prototype.forEach.call(viewOverview.querySelectorAll('[data-total]'), function (el) {
            var key = el.getAttribute('data-total');
            if (key === 'time') {
                el.textContent = api && api.kpis.lastIngestAt ? clockSeconds(api.kpis.lastIngestAt) : '—';
            } else {
                el.textContent = totals[key];
            }
        });
    }

    function topicMetaByName(name) {
        return TOPICS.filter(function (item) { return item.key === name; })[0];
    }

    function clockFromEpoch(time) {
        return clockAt(minuteOfDay(time));
    }

    function clockSeconds(time) {
        var date = new Date(Number(time));
        function pad(value) {
            return value < 10 ? '0' + value : String(value);
        }
        return pad(date.getHours()) + ':' + pad(date.getMinutes()) + ':' + pad(date.getSeconds());
    }

    function renderHeroTime(api) {
        var el = document.getElementById('hero-last-update');
        if (!el) {
            return;
        }
        el.textContent = api && api.kpis && api.kpis.lastIngestAt ? clockSeconds(api.kpis.lastIngestAt) : '—';
    }

    function renderTopicRow(name, parts, produce, consume, produceRate, consumeRate, fail, updated) {
        var safe = esc(name);
        return '<tr data-fail="' + (Number(fail) || 0) + '">'
            + '<td><div class="topic">'
            + '<span class="topic-ico">' + esc(initials(name)) + '</span>'
            + '<a class="topic-name" href="?theme=' + (document.documentElement.getAttribute('data-theme') || 'dark')
            + '&topic=' + encodeURIComponent(name) + '" data-topic="' + safe + '">' + safe + '</a>'
            + '<span class="topic-tag">' + (parts > 0 ? parts + ' 分区' : '分区未上报') + '</span>'
            + '</div></td>'
            + '<td class="num">' + fmt(produce) + '</td>'
            + '<td class="num muted">' + fmt(consume) + '</td>'
            + '<td class="rate">' + fmt1(produceRate) + '<i>条/s</i></td>'
            + '<td class="rate"><span class="num muted">' + fmt1(consumeRate) + '</span><i>条/s</i></td>'
            + '<td class="fail' + (fail ? ' has' : '') + '">' + (fail || '—') + '</td>'
            + '<td><div class="spark">' + sparkline(name.length, fail > 0) + '</div></td>'
            + '<td class="updated">' + updated + '</td>'
            + '</tr>';
    }

    /* ================= Topic 明细 ================= */
    function renderNodeBar(range, topic) {
        var track = document.getElementById('node-track');
        if (!track) {
            return;
        }
        /* 节点分布条只对内置示例节点有分区级拆分数据；业务文件源按节点汇总，用下拉切换即可 */
        var bar = track.parentNode;
        var demoNodes = !!(NODES['node-1'] && NODES['node-2']);
        var demoBar = demoNodes && (nodeKey === 'all' || nodeKey === 'node-1' || nodeKey === 'node-2');
        if (bar) {
            bar.style.display = demoBar ? '' : 'none';
        }
        if (!demoBar) {
            track.innerHTML = '';
            return;
        }
        track.innerHTML = ['node-1', 'node-2'].map(function (key) {
            var pct = consumeShare(topic.key, key) * 100;
            var count = buildWindow(range, topic.share, key, topic.key).consumeSum;
            return '<button class="node-seg ' + (key === 'node-1' ? 'n1' : 'n2')
                + (nodeKey === key ? ' is-active' : '') + '" type="button" data-node="' + key + '"'
                + ' style="flex:' + pct + '">'
                + '<span class="node-seg-name">' + key + ' · ' + esc(NODES[key].host) + '</span>'
                + '<span class="node-seg-stat"><b>' + pct.toFixed(1) + '%</b> · ' + fmt(count) + ' 条</span>'
                + '</button>';
        }).join('');

        Array.prototype.forEach.call(document.querySelectorAll('[data-node="all"]'), function (el) {
            el.classList.toggle('is-active', nodeKey === 'all');
        });
    }

    function renderTopic(force) {
        var range = RANGES[rangeKey];
        var topic = topicMeta();
        if (!topic) {
            // 接口为空或不可用时没有任何 Topic，不能继续读取 topic.key
            document.getElementById('crumb-topic').textContent = '—';
            document.getElementById('topic-name').textContent = '暂无 Topic';
            document.getElementById('topic-avatar').textContent = '—';
            document.getElementById('topic-parts').textContent = '—';
            renderApiPlaceholder('topic', 'state-topic',
                'topic|empty|' + rangeKey + '|' + nodeKey, function () {
                    renderTopic(true);
                });
            return;
        }
        var api = loadTopicApi(topic.key, function () {
            renderTopic();
        }, force);
        if (API_MODE && !api) {
            renderApiPlaceholder('topic', 'state-topic',
                'topic|' + topic.key + '|' + rangeKey + '|' + nodeKey, function () {
                    renderTopic(true);
                });
            return;
        }
        clearApiPlaceholder('state-topic');
        var win = api ? windowFromApi(api) : buildWindow(range, topic.share, nodeKey, topic.key);
        var rates = (seriesMode === 'produce' ? win.produce : win.consume).map(function (value) {
            return value === null || value === undefined ? null : value / win.stepSec;
        });
        var colors = seriesColors();

        document.getElementById('crumb-topic').textContent = topic.key;
        document.getElementById('topic-name').textContent = topic.key;
        document.getElementById('topic-avatar').textContent = initials(topic.key);
        document.getElementById('topic-parts').textContent = topic.parts > 0 ? topic.parts + ' 分区' : '分区未上报';

        var fail = api ? api.kpis.failed : Math.round(topic.failDay * range.minutes / DAY_END * consumeShare(topic.key, nodeKey));
        var state = document.getElementById('topic-state');
        state.textContent = fail > 0 ? '存在失败' : '消费正常';
        state.className = 'state' + (fail > 0 ? ' warn' : '');
        document.getElementById('topic-sub').textContent =
            '统计粒度：单个 Topic · ' + range.label + ' · 视角 ' + NODES[nodeKey].label
            + ' · 页面激活时每 60 秒刷新';

        renderKpis(document.getElementById('kpis-topic'), topic, api ? api.kpis : null, win);
        renderDelayBanner(api);
        renderHeroTime(api);
        renderChart(chartTopicEl, rates, win.labels, 'topic', colors[0], colors[1]);
        setStats(viewTopic, rates);
        renderNodeBar(range, topic);

        var hint = document.getElementById('window-hint-topic');
        if (hint) {
            hint.textContent = '统计窗口 ' + clockAt(win.start) + ' – ' + clockAt(DAY_END)
                + ' · ' + pointCount(win) + ' 个采样点';
        }
        var chartHint = document.getElementById('chart-hint-topic');
        if (chartHint) {
            chartHint.textContent = hintText();
        }
        var note = document.getElementById('note-topic');
        if (note) {
            note.innerHTML = '数据源：' + esc(DATA_SOURCE) + ' · 已按 Topic 过滤 · 视角 <b>' + esc(NODES[nodeKey].label) + '</b>';
        }

        /* 每分钟明细：窗口内全部有数据的分钟，滚动查看；累计列为窗口内自起点起的累计值 */
        var rows = [];
        var realNode = nodeKey === 'all' || nodeKey !== 'node-1' && nodeKey !== 'node-2';
        var validIndexes = [];
        for (var probe = 0; probe < win.produce.length; probe++) {
            if (win.produce[probe] !== null && win.produce[probe] !== undefined) {
                validIndexes.push(probe);
            }
        }
        var runningProduce = 0;
        var runningConsume = 0;
        var cumulative = {};
        validIndexes.forEach(function (index) {
            runningProduce += Number(win.produce[index]) || 0;
            runningConsume += win.consume[index] === null || win.consume[index] === undefined
                ? 0 : Number(win.consume[index]);
            cumulative[index] = { produce: runningProduce, consume: runningConsume };
        });
        var latestCumulativeProduce = 0;
        var latestCumulativeConsume = 0;
        validIndexes.forEach(function (index) {
            var p = win.produceTotal && win.produceTotal[index] !== null && win.produceTotal[index] !== undefined
                ? Number(win.produceTotal[index]) : cumulative[index].produce;
            var c = win.consumeTotal && win.consumeTotal[index] !== null && win.consumeTotal[index] !== undefined
                ? Number(win.consumeTotal[index]) : cumulative[index].consume;
            latestCumulativeProduce = p;
            latestCumulativeConsume = c;
        });
        validIndexes.slice().reverse().forEach(function (index) {
            var produce = Number(win.produce[index]) || 0;
            var consume = win.consume[index] === null || win.consume[index] === undefined
                ? 0 : Number(win.consume[index]);
            var cumProduce = win.produceTotal && win.produceTotal[index] !== null && win.produceTotal[index] !== undefined
                ? Number(win.produceTotal[index]) : cumulative[index].produce;
            var cumConsume = win.consumeTotal && win.consumeTotal[index] !== null && win.consumeTotal[index] !== undefined
                ? Number(win.consumeTotal[index]) : cumulative[index].consume;
            var seconds = win.interval ? (Number(win.interval[index]) || 60) : (win.stepSec || 60);
            var minuteFail = win.failed && win.failed[index] !== null && win.failed[index] !== undefined
                ? Number(win.failed[index]) : 0;
            var lastCell = realNode
                ? '<td class="num muted">' + fmt(produce - consume) + '</td>'
                : '<td class="num muted">' + (consumeShare(topic.key, nodeKey) * 100).toFixed(1) + '%</td>';
            rows.push('<tr>'
                + '<td class="updated">' + win.labels[index] + '</td>'
                + '<td class="num">' + fmt(produce) + '</td>'
                + '<td class="num muted">' + fmt(consume) + '</td>'
                + '<td class="num cum">' + fmt(cumProduce) + '</td>'
                + '<td class="num cum muted">' + fmt(cumConsume) + '</td>'
                + '<td class="rate">' + fmt1(produce / seconds) + '<i>条/s</i></td>'
                + '<td class="rate"><span class="num muted">' + fmt1(consume / seconds) + '</span><i>条/s</i></td>'
                + '<td class="fail' + (minuteFail ? ' has' : '') + '">' + (minuteFail || '—') + '</td>'
                + lastCell
                + '</tr>');
        });
        document.getElementById('topic-rows').innerHTML = rows.length
            ? rows.join('')
            : '<tr><td colspan="9" class="empty-cell">窗口内暂无分钟明细数据</td></tr>';
        document.getElementById('minute-count').textContent = String(rows.length);
        document.getElementById('minute-pager').textContent = '共 ' + validIndexes.length + ' 分钟 · 全部';
        document.getElementById('topic-extra-head').textContent =
            realNode ? '消费延迟（分钟）' : '消费占比';

        var totals = {
            produce: fmt(win.produceSum),
            consume: fmt(win.consumeSum),
            produceTotal: rows.length ? fmt(latestCumulativeProduce) : '—',
            consumeTotal: rows.length ? fmt(latestCumulativeConsume) : '—',
            prate: fmt1(api && typeof api.kpis.produceRateAvg === 'number'
                ? api.kpis.produceRateAvg : win.produceSum / (range.minutes * 60)),
            crate: fmt1(api && typeof api.kpis.consumeRateAvg === 'number'
                ? api.kpis.consumeRateAvg : win.consumeSum / (range.minutes * 60)),
            fail: String(fail)
        };
        Array.prototype.forEach.call(viewTopic.querySelectorAll('[data-topic-total]'), function (el) {
            el.textContent = totals[el.getAttribute('data-topic-total')];
        });
        document.getElementById('topic-total-label').textContent = '窗口合计 · ' + range.label;
    }

    /* ================= Kafka Admin ================= */
    var CLUSTERS = DATA.clusters;
    var TOPIC_NAME_POOL = DATA.topicNamePool;

    function expandTopics(cluster) {
        if (cluster.live && !cluster._topicsLoaded) {
            return [];
        }
        if (cluster._allTopics) {
            return cluster._allTopics;
        }
        var list = cluster.topics.slice();
        var usedPartitions = list.reduce(function (sum, topic) { return sum + topic.partitions; }, 0);
        var remaining = Math.max(0, cluster.topicTotal - list.length);
        var budget = Math.max(0, cluster.partitionTotal - usedPartitions);
        var base = remaining ? Math.floor(budget / remaining) : 0;
        var extra = remaining ? budget - base * remaining : 0;
        var retentions = ['1 天', '3 天', '7 天', '7 天', '30 天', '90 天'];
        for (var i = 0; i < remaining; i++) {
            var partitions = base + (i < extra ? 1 : 0);
            list.push({
                name: TOPIC_NAME_POOL[i % TOPIC_NAME_POOL.length] + '-' + ('00' + (i + 1)).slice(-3),
                partitions: partitions,
                rf: cluster.rf,
                retention: retentions[i % retentions.length],
                size: (partitions * 0.34 + (i % 7) * 0.21 + 0.4).toFixed(1) + ' GB',
                policy: i % 9 === 4 ? 'compact' : 'delete'
            });
        }
        cluster._allTopics = list;
        return list;
    }

    function groupTopics(group) {
        if (!group.topics || group.topics === '—') {
            return [];
        }
        return group.topics.split(',').map(function (item) { return item.trim(); }).filter(function (item) {
            return item.length > 0;
        });
    }

    var GROUP_NAME_POOL = DATA.groupNamePool;

    function expandGroups(cluster) {
        if (cluster.live && !cluster._groupsLoaded) {
            return [];
        }
        if (cluster._allGroups) {
            return cluster._allGroups;
        }
        var list = cluster.groups.slice();
        var remaining = Math.max(0, cluster.groupTotal - list.length);
        var topics = expandTopics(cluster).filter(function (topic) { return !topic.internal; });
        var memberCycle = [2, 4, 6, 3, 8, 1];
        for (var i = 0; i < remaining; i++) {
            var empty = i % 11 === 10;
            var first = topics[(i * 3 + 4) % topics.length];
            var second = topics[(i * 5 + 7) % topics.length];
            list.push({
                name: GROUP_NAME_POOL[i % GROUP_NAME_POOL.length] + '-' + ('0' + (i + 2)).slice(-2),
                state: empty ? 'Empty' : 'Stable',
                members: empty ? 0 : memberCycle[i % memberCycle.length],
                topics: empty ? '—' : (i % 4 === 0 ? first.name + ', ' + second.name : first.name),
                lag: empty ? 0 : (i % 9) * 137 + (i % 4) * 260 + 40,
                coordinator: 1 + (i % cluster.brokers.length)
            });
        }
        cluster._allGroups = list;
        return list;
    }

    var clusterKey = params.get('cluster')
        || ((CLUSTERS.filter(function (item) { return item.live; })[0] || CLUSTERS[0] || {}).key)
        || 'prod-east';
    if (!CLUSTERS.some(function (item) { return item.key === clusterKey; })) {
        var firstLive = CLUSTERS.filter(function (item) { return item.live; })[0];
        clusterKey = firstLive ? firstLive.key : (CLUSTERS[0] ? CLUSTERS[0].key : 'prod-east');
    }
    var adminTab = params.get('admin') || 'overview';
    if (['overview', 'topics', 'groups', 'consumption'].indexOf(adminTab) === -1) {
        adminTab = 'overview';
    }
    var consumptionTopicKey = params.get('ctopic') || 'risk-alert';
    var consumptionGroupKey = params.get('cgroup') || '';
    var consumptionPartitionKey = params.get('cpartition') || 'all';
    var consumptionRangeStart = params.get('cstart') || '00:00:00';
    var consumptionRangeEnd = params.get('cend') || '23:59:59';
    var consumptionShowAll = params.get('call') === '1';

    function currentCluster() {
        return CLUSTERS.filter(function (item) { return item.key === clusterKey; })[0];
    }

    function topicStatus(topic, cluster) {
        if (topic.status) {
            return topic.status;
        }
        return cluster.urp > 0 && topic.rf > 1 ? '正常' : '正常';
    }

    function renderClusterList() {
        var list = document.getElementById('cluster-list');
        list.innerHTML = CLUSTERS.map(function (cluster) {
            return '<button class="cluster-item' + (cluster.key === clusterKey ? ' is-active' : '')
                + '" type="button" data-cluster="' + esc(cluster.key) + '">'
                + '<span class="cluster-dot' + (cluster.status === '告警' ? ' warn' : '') + '"></span>'
                + '<span class="cluster-text">'
                + '<span class="cluster-item-name">' + esc(cluster.name)
                + '<em class="cluster-env">' + esc(cluster.env) + '</em></span>'
                + '<span class="cluster-item-meta">' + cluster.brokers.length + ' brokers · '
                + esc(cluster.bootstrap.split(',')[0]) + '</span>'
                + '</span></button>';
        }).join('');
    }

    function renderAdminHeader() {
        var cluster = currentCluster();
        document.getElementById('admin-name').textContent = cluster.name;
        document.getElementById('admin-env').textContent = cluster.env;
        var state = document.getElementById('admin-state');
        state.textContent = cluster.status;
        state.className = 'state' + (cluster.status === '告警' ? ' warn' : '');
        document.getElementById('admin-sub').textContent =
            cluster.bootstrap + ' · ' + cluster.brokers.length + ' brokers · '
            + (cluster.version && cluster.version !== 'null' && cluster.version !== '—'
                ? 'v' + cluster.version : '版本待同步');
        document.getElementById('admin-topic-pill').textContent = String(cluster.topicTotal);
        document.getElementById('admin-group-pill').textContent = String(cluster.groupTotal);
    }

    function renderAdminOverview() {
        var cluster = currentCluster();
        var brokerRows = cluster.brokers.length ? cluster.brokers.map(function (broker) {
            var isController = broker.id === cluster.controller;
            return '<tr>'
                + '<td class="mono"><b>broker-' + broker.id + '</b></td>'
                + '<td class="mono muted">' + esc(broker.host) + ':' + (broker.port || 9092) + '</td>'
                + '<td class="muted">' + esc(broker.rack) + '</td>'
                + '<td>' + (isController ? '<span class="role-pill">Controller</span>' : '<span class="muted">Follower</span>') + '</td>'
                + '<td class="num">' + fmt(broker.leaders) + '</td>'
                + '<td class="num muted">' + fmt(broker.replicas) + '</td>'
                + '<td><span class="state">在线</span></td>'
                + '</tr>';
        }).join('') : '<tr><td colspan="7" class="muted">' + (cluster._loading ? '正在读取 Broker…' : '暂无 Broker 数据') + '</td></tr>';

        var healthRows = [
            { label: 'Controller', value: cluster.controller ? 'broker-' + cluster.controller + ' · 正常' : '—', ok: !!cluster.controller },
            { label: '离线分区', value: cluster.offline + ' 个', ok: cluster.offline === 0 },
            { label: '副本不足分区', value: cluster.urp + ' 个', ok: cluster.urp === 0 },
            { label: '磁盘使用率', value: cluster.live ? '暂未采集' : cluster.disk + '%', ok: true },
            { label: 'Admin 连接', value: cluster.snapshotError ? '部分降级' : '正常', ok: !cluster.snapshotError }
        ].map(function (row) {
            return '<div class="health-row"><span>' + row.label + '</span><b class="' + (row.ok ? 'ok' : 'warn') + '">'
                + row.value + '</b></div>';
        }).join('');

        var warning = cluster.snapshotError
            ? '<div class="admin-alert"><b>部分数据不可用</b><span>' + esc(cluster.snapshotError)
                + '</span><span class="hint">Topic 与 Broker 元数据仍可正常查看；请检查 Broker 的 advertised.listeners 是否可被本机访问。</span></div>'
            : '';

        document.getElementById('admin-panel-overview').innerHTML = warning
            + '<div class="kpis admin-kpis">'
            + kpiCard('server', 'Broker 节点', cluster.brokers.length + '<span class="unit">个</span>',
                cluster.brokers.length + ' 个节点 · 全部在线')
            + kpiCard('topic', 'Topics', fmt(cluster.topicTotal) + '<span class="unit">个</span>',
                '含内部 Topic · ' + cluster.partitionTotal + ' 个分区')
            + kpiCard('layers', '分区副本', fmt(cluster.replicas || cluster.partitionTotal * cluster.rf) + '<span class="unit">份</span>',
                '默认 RF ' + cluster.rf + ' · 来自分区元数据')
            + kpiCard('group', '消费者组', fmt(cluster.groupTotal) + '<span class="unit">个</span>',
                '来自 AdminClient.listConsumerGroups()', true)
            + '</div>'
            + '<article class="card table-card">'
            + '<div class="table-head"><div><h3>Broker 节点</h3>'
            + '<p class="hint">Leader / 副本分布与节点状态，数据来自 AdminClient.describeCluster()</p></div>'
            + '<span class="flex"></span><span class="tag node">' + cluster.brokers.length + ' 在线</span></div>'
            + '<div class="table-wrap"><table class="admin-table">'
            + '<colgroup><col style="width:12%"><col style="width:24%"><col style="width:10%"><col style="width:14%">'
            + '<col style="width:13%"><col style="width:13%"><col style="width:14%"></colgroup>'
            + '<thead><tr><th>Broker</th><th>Host</th><th>Rack</th><th>角色</th><th>Leader 分区</th><th>副本数</th><th>状态</th></tr></thead>'
            + '<tbody>' + brokerRows + '</tbody></table></div></article>'
            + '<div class="admin-grid">'
            + '<article class="card panel-pad"><h3>集群信息</h3><dl class="kv admin-kv">'
            + '<div><dt>Cluster ID</dt><dd class="mono">' + esc(cluster.clusterId) + '</dd></div>'
            + '<div><dt>Kafka 版本</dt><dd>' + esc(cluster.version) + '</dd></div>'
            + '<div><dt>Controller</dt><dd>broker-' + esc(cluster.controller) + '</dd></div>'
            + '<div><dt>安全协议</dt><dd>' + esc(cluster.security) + '</dd></div>'
            + '<div><dt>分区总数</dt><dd>' + fmt(cluster.partitionTotal) + '</dd></div>'
            + '<div><dt>默认副本数</dt><dd>' + cluster.rf + '</dd></div>'
            + '</dl></article>'
            + '<article class="card panel-pad"><h3>集群健康</h3><div class="health-list">' + healthRows + '</div></article>'
            + '</div>';
    }

    function renderAdminTopics() {
        var cluster = currentCluster();
        var topics = expandTopics(cluster);
        var panel = document.getElementById('admin-panel-topics');
        // 60 秒刷新会整块重写面板，先把搜索词、筛选态、滚动位置收好，刷新后还原
        var prevInput = panel.querySelector('[data-topic-search]');
        var keepSearch = prevInput ? prevInput.value : '';
        var keepOnlyBad = !!panel.querySelector('[data-topic-filter].is-active');
        var prevWrap = panel.querySelector('.table-wrap.scroll-y');
        var keepScroll = prevWrap ? prevWrap.scrollTop : 0;

        var loading = cluster.live && !cluster._topicsLoaded;
        var rows;
        if (loading) {
            rows = '<tr><td colspan="9" class="muted">正在通过 AdminClient 读取 Topic 列表…</td></tr>';
        } else if (!topics.length) {
            rows = '<tr><td colspan="9" class="muted">当前集群没有 Topic</td></tr>';
        } else {
            rows = topics.map(function (topic) {
                var status = topicStatus(topic, cluster);
                var earliest = topic.earliestOffset;
                var latest = topic.latestOffset;
                var offsetHint = topic.offsetPartial ? ' title="部分分区离线，仅统计可用分区"' : '';
                var earliestText = earliest === undefined || earliest === null || earliest < 0 ? '—' : fmt(earliest) + (topic.offsetPartial ? ' *' : '');
                var latestText = latest === undefined || latest === null || latest < 0 ? '—' : fmt(latest) + (topic.offsetPartial ? ' *' : '');
                var safeName = esc(topic.name);
                return '<tr data-topic="' + safeName + '" data-status="' + status + '">'
                    + '<td><div class="topic-cell"><span class="topic-ico sm">' + esc(initials(topic.name)) + '</span>'
                    + '<span class="mono">' + safeName + '</span>'
                    + (topic.internal ? '<span class="tag node">内部</span>' : '') + '</div></td>'
                    + '<td class="num">' + topic.partitions + '</td>'
                    + '<td class="num mono offset-cell"' + offsetHint + '>' + earliestText + '</td>'
                    + '<td class="num mono offset-cell"' + offsetHint + '>' + latestText + '</td>'
                    + '<td class="num muted">' + topic.rf + '</td>'
                    + '<td class="muted">' + esc(topic.retention) + '</td>'
                    + '<td><span class="policy">' + esc(topic.policy) + '</span></td>'
                    + '<td><span class="state' + (status === '正常' ? '' : ' warn') + '">' + status + '</span></td>'
                    + '<td class="row-arrow">›</td>'
                    + '</tr>';
            }).join('');
        }

        panel.innerHTML =
            '<article class="card table-card">'
            + '<div class="table-head"><div><h3>Topics</h3>'
            + '<p class="hint">共 ' + cluster.topicTotal + ' 个 · 下拉查看全部 · 点击行查看分区、副本与配置 · 带 * 表示部分分区离线，仅统计可用分区</p></div>'
            + '<span class="flex"></span>'
            + '<span class="count-pill" id="admin-topic-shown">' + cluster.topicTotal + ' / ' + cluster.topicTotal + '</span>'
            + '<label class="search"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2">'
            + '<circle cx="11" cy="11" r="7"/><path d="M20 20l-3.5-3.5"/></svg>'
            + '<input type="text" placeholder="搜索 Topic" data-topic-search></label>'
            + '<button class="filter-pill" type="button" data-topic-filter><span class="box"></span>仅看异常</button></div>'
            + '<div class="table-wrap scroll-y"><table class="admin-table">'
            + '<colgroup><col style="width:26%"><col style="width:7%"><col style="width:12%"><col style="width:12%">'
            + '<col style="width:6%"><col style="width:12%"><col style="width:11%"><col style="width:10%"><col style="width:4%"></colgroup>'
            + '<thead><tr><th>Topic</th><th>分区</th><th>最早偏移量</th><th>最新偏移量</th><th>副本</th><th>保留</th><th>清理策略</th><th>状态</th><th></th></tr></thead>'
            + '<tbody>' + rows + '</tbody></table></div></article>';

        var input = panel.querySelector('[data-topic-search]');
        if (input) {
            input.value = keepSearch;
        }
        if (keepOnlyBad) {
            var toggle = panel.querySelector('[data-topic-filter]');
            if (toggle) {
                toggle.classList.add('is-active');
            }
        }
        var wrap = panel.querySelector('.table-wrap.scroll-y');
        if (wrap) {
            wrap.scrollTop = keepScroll;
        }
        filterTopicRows();
    }

    function filterTopicRows() {
        var panel = document.getElementById('admin-panel-topics');
        var input = panel.querySelector('[data-topic-search]');
        var toggle = panel.querySelector('[data-topic-filter]');
        var count = panel.querySelector('#admin-topic-shown');
        if (!input || !toggle || !count) {
            return;
        }
        var query = input.value.trim().toLowerCase();
        var onlyBad = toggle.classList.contains('is-active');
        var visible = 0;
        Array.prototype.forEach.call(panel.querySelectorAll('tbody tr[data-topic]'), function (row) {
            var nameMatch = row.getAttribute('data-topic').toLowerCase().indexOf(query) !== -1;
            var statusMatch = !onlyBad || row.getAttribute('data-status') !== '正常';
            var show = nameMatch && statusMatch;
            row.hidden = !show;
            if (show) {
                visible += 1;
            }
        });
        var total = currentCluster().topicTotal;
        count.textContent = visible + ' / ' + (typeof total === 'number' ? total : visible);
    }

    function renderAdminGroups() {
        var cluster = currentCluster();
        var groups = expandGroups(cluster);
        var panel = document.getElementById('admin-panel-groups');
        var prevInput = panel.querySelector('[data-group-search]');
        var keepSearch = prevInput ? prevInput.value : '';
        var prevWrap = panel.querySelector('.table-wrap.scroll-y');
        var keepScroll = prevWrap ? prevWrap.scrollTop : 0;

        var loading = cluster.live && !cluster._groupsLoaded;
        var rows;
        if (loading) {
            rows = '<tr><td colspan="7" class="muted">正在通过 AdminClient 读取消费者组…</td></tr>';
        } else if (groups.length) {
            rows = groups.map(function (group) {
                var lagWarn = group.lag > 10000;
                var safeName = esc(group.name);
                return '<tr data-group="' + safeName + '">'
                    + '<td class="mono"><b>' + safeName + '</b></td>'
                    + '<td><span class="state' + (group.state === 'Empty' ? ' off' : '') + '">' + esc(group.state) + '</span></td>'
                    + '<td class="num">' + group.members + '</td>'
                    + '<td class="muted mono ellipsis">' + esc(group.topics) + '</td>'
                    + '<td class="num ' + (lagWarn ? 'warn-text' : '') + '">' + fmt(group.lag) + '</td>'
                    + '<td class="muted mono">broker-' + group.coordinator + '</td>'
                    + '<td class="row-arrow">›</td>'
                    + '</tr>';
            }).join('');
        } else {
            rows = '<tr><td colspan="7" class="muted">'
                + esc(cluster.snapshotError || '当前集群没有消费者组')
                + '</td></tr>';
        }

        panel.innerHTML =
            '<article class="card table-card">'
            + '<div class="table-head"><div><h3>消费者组</h3>'
            + '<p class="hint">共 ' + cluster.groupTotal + ' 个 · 下拉查看全部 · 点击行查看成员、分区分配与 Lag</p></div>'
            + '<span class="flex"></span>'
            + '<span class="count-pill" id="admin-group-shown">' + cluster.groupTotal + ' / ' + cluster.groupTotal + '</span>'
            + '<label class="search"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2">'
            + '<circle cx="11" cy="11" r="7"/><path d="M20 20l-3.5-3.5"/></svg>'
            + '<input type="text" placeholder="搜索消费者组" data-group-search></label>'
            + '</div>'
            + '<div class="table-wrap scroll-y"><table class="admin-table">'
            + '<colgroup><col style="width:26%"><col style="width:10%"><col style="width:8%"><col style="width:24%">'
            + '<col style="width:12%"><col style="width:14%"><col style="width:4%"></colgroup>'
            + '<thead><tr><th>消费者组</th><th>状态</th><th>成员</th><th>订阅 Topic</th><th>总 Lag</th><th>Coordinator</th><th></th></tr></thead>'
            + '<tbody>' + rows + '</tbody></table></div></article>';

        var input = panel.querySelector('[data-group-search]');
        if (input) {
            input.value = keepSearch;
        }
        var wrap = panel.querySelector('.table-wrap.scroll-y');
        if (wrap) {
            wrap.scrollTop = keepScroll;
        }
        filterGroupRows();
    }

    function filterGroupRows() {
        var panel = document.getElementById('admin-panel-groups');
        var input = panel.querySelector('[data-group-search]');
        if (!input) {
            return;
        }
        var query = input.value.trim().toLowerCase();
        var visible = 0;
        Array.prototype.forEach.call(panel.querySelectorAll('tbody tr[data-group]'), function (row) {
            var show = row.getAttribute('data-group').toLowerCase().indexOf(query) !== -1;
            row.hidden = !show;
            if (show) {
                visible += 1;
            }
        });
        var count = panel.querySelector('#admin-group-shown');
        if (count) {
            var total = currentCluster().groupTotal;
            count.textContent = visible + ' / ' + (typeof total === 'number' ? total : visible);
        }
    }

    var LAG_COLORS = DATA.lagColors;

    function buildPartitionStats(topic) {
        var stats = [];
        for (var i = 0; i < topic.partitions; i++) {
            var end = 1280000 + (i * 173) % 24000 + topic.partitions * 37;
            var lag = 320 + (i * 977) % 5200 + (i % 5 === 0 ? 1800 : 0);
            stats.push({
                partition: i,
                end: end,
                lag: lag,
                rate: 35 + (i * 29) % 110,
                current: end - lag
            });
        }
        return stats;
    }

    function parseClock(value, fallback) {
        var match = /^(\d{1,2}):(\d{2})(?::(\d{2}))?$/.exec(String(value || '').trim());
        if (!match) {
            return fallback;
        }
        var hour = Math.min(23, parseInt(match[1], 10));
        var minute = Math.min(59, parseInt(match[2], 10));
        var second = Math.min(59, parseInt(match[3] || '0', 10));
        return hour * 3600 + minute * 60 + second;
    }

    function clockText(seconds, withSeconds) {
        var hour = Math.floor(seconds / 3600) % 24;
        var minute = Math.floor(seconds / 60) % 60;
        var second = Math.floor(seconds % 60);
        var text = ('0' + hour).slice(-2) + ':' + ('0' + minute).slice(-2);
        return withSeconds ? text + ':' + ('0' + second).slice(-2) : text;
    }

    function buildTimePoints(startSec, endSec) {
        var span = Math.max(60, endSec - startSec);
        var step = span > 6 * 3600 ? 300 : span > 2 * 3600 ? 120 : 60;
        var seconds = [];
        for (var value = startSec; value < endSec; value += step) {
            seconds.push(value);
        }
        seconds.push(endSec);
        return {
            seconds: seconds,
            labels: seconds.map(function (item) { return clockText(item, false); })
        };
    }

    function lagSeries(stats, partition, seconds) {
        var stat = stats[partition];
        var raw = seconds.map(function (second) {
            var minute = second / 60;
            var daily = 0.58 + 0.26 * Math.sin((minute / 1440) * Math.PI * 2 - 1.9);
            var swing = 0.06 * Math.sin((minute / 1440) * Math.PI * 4 + partition * 0.8);
            var noise = 0.035 * Math.sin(minute * 0.07 + partition * 1.3);
            var spike = Math.abs(minute - 1265) < 35 ? 0.08 : 0;
            return Math.max(0.12, daily + swing + noise + spike);
        });
        var last = raw[raw.length - 1];
        return raw.map(function (value) {
            return Math.max(30, Math.round(stat.lag * value / last));
        });
    }

    function renderLagChart(element, series, labels) {
        if (!element) {
            return;
        }
        if (!series.length || !labels || labels.length < 2) {
            element.innerHTML = '<div class="empty-state"><b>暂无足够的采样点</b>'
                + '<span>趋势图至少需要 2 个采集点；刚开启采集或区间太短时会出现这种情况。</span></div>';
            return;
        }
        var W = 1000;
        var H = 320;
        var pad = { left: 52, right: 24, top: 18, bottom: 30 };
        var plotW = W - pad.left - pad.right;
        var plotH = H - pad.top - pad.bottom;
        var baseline = pad.top + plotH;
        var allValues = series.reduce(function (acc, item) {
            return acc.concat(item.values.filter(function (value) { return value !== null && value !== undefined; }));
        }, []);
        var maxValue = allValues.length ? Math.max.apply(null, allValues) : 0;
        var steps = [10, 20, 25, 50, 100, 200, 500, 1000, 2000, 5000, 10000, 20000, 50000];
        var step = steps[steps.length - 1];
        for (var s = 0; s < steps.length; s++) {
            if (maxValue * 1.15 / steps[s] <= 5.4) {
                step = steps[s];
                break;
            }
        }
        var maxY = Math.max(step, Math.ceil(maxValue * 1.15 / step) * step);
        var count = labels.length;

        function px(index) {
            return pad.left + index * plotW / (count - 1);
        }

        function py(value) {
            return pad.top + (1 - value / maxY) * plotH;
        }

        function axisText(value) {
            return value >= 1000 ? (value / 1000) + 'k' : String(value);
        }

        var svg = [];
        svg.push('<svg viewBox="0 0 ' + W + ' ' + H + '" role="img" aria-label="消费延迟趋势">');
        for (var value = 0; value <= maxY + 0.001; value += step) {
            var gridY = py(value);
            svg.push('<line x1="' + pad.left + '" y1="' + gridY + '" x2="' + (W - pad.right) + '" y2="' + gridY
                + '" stroke="var(--jb-chart-grid)" stroke-width="1" stroke-dasharray="3 5"/>');
            svg.push('<text x="' + (pad.left - 12) + '" y="' + (gridY + 4)
                + '" text-anchor="end" font-size="10.5" fill="var(--jb-text-3)" font-family="var(--jb-mono)">'
                + axisText(value) + '</text>');
        }
        var labelStep = Math.max(1, Math.ceil(count / 6));
        for (var t = 0; t < count; t += labelStep) {
            svg.push('<text x="' + px(t) + '" y="' + (H - 6)
                + '" text-anchor="middle" font-size="10.5" fill="var(--jb-text-3)" font-family="var(--jb-mono)">'
                + labels[t] + '</text>');
        }

        series.forEach(function (item, index) {
            var color = item.color || LAG_COLORS[index % LAG_COLORS.length];
            // 不同分区的采集点数量可能不一致，缺失点用 null 表示，按连续段分别画，不做插值
            var runs = [];
            var current = [];
            item.values.forEach(function (value, i) {
                if (value === null || value === undefined) {
                    if (current.length) {
                        runs.push(current);
                        current = [];
                    }
                    return;
                }
                current.push({ x: px(i), y: py(value), index: i, value: value });
            });
            if (current.length) {
                runs.push(current);
            }
            if (!runs.length) {
                return;
            }
            var single = series.length === 1;
            runs.forEach(function (points, runIndex) {
                if (points.length < 2) {
                    svg.push('<circle cx="' + points[0].x.toFixed(2) + '" cy="' + points[0].y.toFixed(2)
                        + '" r="2.4" fill="' + color + '" opacity="0.9"/>');
                    return;
                }
                var path = smoothPath(points);
                if (single) {
                    svg.push('<defs><linearGradient id="lag-area" x1="0" y1="0" x2="0" y2="1">'
                        + '<stop offset="0%" stop-color="' + color + '" stop-opacity="0.28"/>'
                        + '<stop offset="100%" stop-color="' + color + '" stop-opacity="0"/></linearGradient></defs>');
                    svg.push('<path d="' + path + ' L ' + points[points.length - 1].x.toFixed(2) + ' ' + baseline
                        + ' L ' + points[0].x.toFixed(2) + ' ' + baseline + ' Z" fill="url(#lag-area)"/>');
                }
                svg.push('<path d="' + path + '" fill="none" stroke="' + color + '"'
                    + ' stroke-width="' + (single ? '2.6' : '1.8') + '"'
                    + ' stroke-linecap="round" stroke-linejoin="round" opacity="' + (single ? '1' : '0.9') + '"/>');
                if (runIndex === runs.length - 1) {
                    var tail = points[points.length - 1];
                    svg.push('<circle cx="' + tail.x.toFixed(2) + '" cy="' + tail.y.toFixed(2) + '" r="'
                        + (single ? '4' : '2.6') + '" fill="' + color + '"/>');
                    if (single) {
                        svg.push('<text x="' + (tail.x - 10).toFixed(2) + '" y="' + Math.max(tail.y - 10, 16)
                            + '" text-anchor="end" font-size="11.5" fill="' + color + '" font-family="var(--jb-mono)" font-weight="600">'
                            + fmt(tail.value) + '</text>');
                    }
                }
            });
        });

        svg.push('</svg>');
        element.innerHTML = svg.join('');
    }

    function renderAdminConsumption() {
        var cluster = currentCluster();
        var panel = document.getElementById('admin-panel-consumption');
        if (cluster.live && !cluster._topicsLoaded) {
            panel.innerHTML = '<article class="card panel-pad"><div class="empty-state"><b>正在加载集群元数据…</b>'
                + '<span>首次进入或切换集群需要先拉一次全量快照。</span></div></article>';
            return;
        }
        var topics = expandTopics(cluster).filter(function (topic) { return !topic.internal; });
        if (!topics.length) {
            panel.innerHTML = '<article class="card panel-pad"><div class="empty-state"><b>该集群没有业务 Topic</b>'
                + '<span>Lag 采集只针对业务 Topic，系统 Topic（__ 开头）不参与。</span></div></article>';
            return;
        }
        var topic = topics.filter(function (item) { return item.name === consumptionTopicKey; })[0];
        if (!topic) {
            topic = topics[0];
            consumptionTopicKey = topic.name;
        }
        var topicGroups = expandGroups(cluster).filter(function (group) {
            return group.topics && group.topics.split(',').map(function (item) { return item.trim(); })
                .indexOf(topic.name) !== -1;
        });
        if (!topicGroups.length && !cluster.live) {
            topicGroups = [{ name: '未采集组', state: 'Empty', members: 0, topics: topic.name, lag: 0, coordinator: 1 }];
        }
        if (!consumptionGroupKey || !topicGroups.some(function (group) { return group.name === consumptionGroupKey; })) {
            consumptionGroupKey = topicGroups.length ? topicGroups[0].name : '';
        }
        var groupScale = !topicGroups.length || consumptionGroupKey === topicGroups[0].name ? 1 : 0.62;
        if (consumptionPartitionKey !== 'all') {
            var parsed = parseInt(consumptionPartitionKey, 10);
            if (isNaN(parsed) || parsed < 0 || parsed >= topic.partitions) {
                consumptionPartitionKey = 'all';
            }
        }

        var apiConsumption = loadConsumptionApi(cluster.key, topic.name, consumptionGroupKey, !!cluster.live,
            function () {
                if (adminTab === 'consumption') {
                    renderAdminConsumption();
                }
            });
        /* 接口模式下不展示内置演示数据：接口未返回前先留空，等回调重绘真实值，避免页面出现编造数值 */
        var rawStats = apiConsumption ? apiConsumption.partitions.partitions : ((cluster.live || API_MODE) ? [] : buildPartitionStats(topic));
        var stats = rawStats.map(function (item) {
            var lag = apiConsumption ? Math.max(0, Math.round(item.logOffset !== undefined ? item.logOffset : item.lag)) : Math.max(0, Math.round(item.lag * groupScale));
            return {
                partition: item.partition,
                current: item.current !== undefined ? item.current : Math.max(0, item.end - lag),
                end: item.end !== undefined ? item.end : item.logEnd,
                lag: lag,
                rate: item.rate || 0,
                noCommit: !!item.noCommit
            };
        });

        if (!stats.length) {
            panel.innerHTML = consumptionEmptyHtml(cluster, topics, topic, topicGroups);
            return;
        }
        // 真实集群消费者组接口降级时页面读不到订阅组，这里采用后端返回的“主组”
        if (!consumptionGroupKey && apiConsumption && apiConsumption.partitions.group) {
            consumptionGroupKey = apiConsumption.partitions.group;
        }
        var totalLag = stats.reduce(function (sum, item) { return sum + item.lag; }, 0);
        var totalRate = stats.reduce(function (sum, item) { return sum + item.rate; }, 0);
        var maxStat = stats.reduce(function (max, item) { return item.lag > max.lag ? item : max; }, stats[0]);
        var selected = consumptionPartitionKey === 'all' ? null : parseInt(consumptionPartitionKey, 10);

        var topicOptions = topics.map(function (item) {
            return '<option value="' + esc(item.name) + '"' + (item.name === topic.name ? ' selected' : '') + '>'
                + esc(item.name) + '（' + item.partitions + ' 分区）</option>';
        }).join('');
        var groupOptions = topicGroups.map(function (group) {
            return '<option value="' + esc(group.name) + '"' + (group.name === consumptionGroupKey ? ' selected' : '') + '>'
                + esc(group.name) + ' · ' + esc(group.state) + '</option>';
        }).join('');
        if (!groupOptions) {
            var resolvedGroup = apiConsumption && apiConsumption.partitions.group ? apiConsumption.partitions.group : '';
            groupOptions = '<option value="' + esc(resolvedGroup) + '" selected>'
                + esc(resolvedGroup || '自动选择主组（暂未读到订阅组）') + '</option>';
        }
        var partitionOptions = '<option value="all"' + (selected === null ? ' selected' : '') + '>全部 '
            + topic.partitions + ' 个分区</option>'
            + stats.map(function (item) {
                return '<option value="' + item.partition + '"' + (selected === item.partition ? ' selected' : '') + '>P'
                    + item.partition + '</option>';
            }).join('');

        var startSec = parseClock(consumptionRangeStart, 0);
        var endSec = parseClock(consumptionRangeEnd, 86399);
        if (endSec <= startSec) {
            endSec = Math.min(86399, startSec + 3600);
        }
        consumptionRangeStart = clockText(startSec, true);
        consumptionRangeEnd = clockText(endSec, true);
        var timePoints = buildTimePoints(startSec, endSec);
        var sampleCount = timePoints.seconds.length;

        var progressRows = stats.map(function (item) {
            return '<tr data-consume-partition="' + item.partition + '"'
                + (selected === item.partition ? ' class="is-selected"' : '') + '>'
                + '<td class="mono"><b>P' + item.partition + '</b></td>'
                + '<td class="num muted">' + fmt(item.current) + '</td>'
                + '<td class="num muted">' + fmt(item.end) + '</td>'
                + '<td class="num ' + (item.lag > 5000 ? 'warn-text' : '') + '">' + fmt(item.lag) + '</td>'
                + '<td class="num muted">' + item.rate + ' 条/秒</td>'
                + '<td><span class="state' + (item.lag > 5000 ? ' warn' : '') + '">'
                + (item.lag > 5000 ? '落后' : '正常') + '</span></td></tr>';
        }).join('');

        var showAllEffective = selected === null && (consumptionShowAll || stats.length <= 8);
        var topStats = stats.slice().sort(function (a, b) { return b.lag - a.lag; }).slice(0, 8)
            .sort(function (a, b) { return a.partition - b.partition; });
        var chartStats = selected !== null
            ? stats.filter(function (item) { return item.partition === selected; })
            : (showAllEffective ? stats : topStats);
        var chartLabels = timePoints.labels;
        var series;
        if (apiConsumption && apiConsumption.trend && apiConsumption.trend.series.length) {
            // 各分区采样点可能不一致，先取所有时间点的并集，再按时间对齐，缺的点留 null
            var timeSet = {};
            apiConsumption.trend.series.forEach(function (line) {
                (line.points || []).forEach(function (point) { timeSet[point.time] = true; });
            });
            var times = Object.keys(timeSet).map(Number).filter(function (value) { return !isNaN(value); });
            times.sort(function (a, b) { return a - b; });
            chartLabels = times.map(function (time) { return clockFromEpoch(time); });
            series = apiConsumption.trend.series.map(function (line) {
                var byTime = {};
                (line.points || []).forEach(function (point) { byTime[point.time] = point.logOffset !== undefined ? point.logOffset : point.lag; });
                return {
                    partition: line.partition,
                    values: times.map(function (time) {
                        return Object.prototype.hasOwnProperty.call(byTime, time) ? byTime[time] : null;
                    }),
                    color: LAG_COLORS[line.partition % LAG_COLORS.length]
                };
            });
        } else {
            series = chartStats.map(function (item) {
                return {
                    partition: item.partition,
                    values: lagSeries(stats, item.partition, timePoints.seconds),
                    color: LAG_COLORS[item.partition % LAG_COLORS.length]
                };
            });
        }
        sampleCount = chartLabels.length;

        var legendSeries = series.slice(0, 8);
        var legendItems = legendSeries.map(function (item) {
            return '<span class="legend-item"><i style="background:' + item.color + '"></i>P' + item.partition + '</span>';
        }).join('');
        var hiddenCount = Math.max(0, series.length - legendSeries.length);
        var truncated = selected === null && !showAllEffective && stats.length > chartStats.length;

        document.getElementById('admin-panel-consumption').innerHTML =
            '<div class="consume-toolbar card">'
            + '<label class="mini-field big"><span>Topic</span><select id="consume-topic">' + topicOptions + '</select></label>'
            + '<label class="mini-field big"><span>消费者组</span><select id="consume-group">' + groupOptions + '</select></label>'
            + '<span class="flex"></span>'
            + '<span class="tag local">' + lagIntervalText() + ' 抓取入库</span>'
            + '<span class="hint">最近抓取 ' + (apiConsumption && apiConsumption.partitions.collectTime
                ? dateTimeText(apiConsumption.partitions.collectTime) : '—') + ' · 频率可在「采集配置」调整</span>'
            + '</div>'
            + '<div class="kpis admin-kpis consume-kpis">'
            + kpiCard('topic', 'Topic 分区', topic.partitions + '<span class="unit">个</span>', esc(topic.name) + ' · RF ' + topic.rf)
            + kpiCard('delay', '总 Lag', fmt(totalLag) + '<span class="unit">条</span>', esc(consumptionGroupKey) + ' · 全部分区合计', true)
            + kpiCard('activity', '消费速率', fmt(totalRate) + '<span class="unit">条/秒</span>', esc(consumptionGroupKey) + ' · 全部分区当前合计')
            + kpiCard('layers', '最大分区 Lag', fmt(maxStat.lag) + '<span class="unit">条</span>', 'P' + maxStat.partition, maxStat.lag > 5000)
            + '</div>'
            + '<article class="card table-card consume-table">'
            + '<div class="table-head"><div><h3>分区消费进度</h3>'
            + '<p class="hint">' + esc(topic.name) + ' · ' + esc(consumptionGroupKey) + ' · ' + lagIntervalText()
            + '抓取一次并写入 kafka_partition_lag，点击行可在下方只看该分区</p></div>'
            + '<span class="flex"></span><span class="count-pill">' + topic.partitions + ' 个分区</span></div>'
            + '<div class="table-wrap scroll-y compact"><table class="admin-table">'
            + '<colgroup><col style="width:12%"><col style="width:22%"><col style="width:22%"><col style="width:18%">'
            + '<col style="width:14%"><col style="width:12%"></colgroup>'
            + '<thead><tr><th>分区</th><th>当前 Offset</th><th>Log End</th><th>Lag</th><th>消费速率</th><th>状态</th></tr></thead>'
            + '<tbody>' + progressRows + '</tbody></table></div></article>'
            + '<article class="card lag-card">'
            + '<div class="chart-head">'
            + '<div class="chart-title"><h3>消费延迟趋势</h3>'
            + '<p class="hint">' + esc(consumptionGroupKey) + ' · ' + (selected === null
                ? (truncated
                    ? '默认展示 Lag 最高的前 8 个分区（共 ' + topic.partitions + ' 个）'
                    : '全部 ' + topic.partitions + ' 个分区 · 每条曲线对应一个分区')
                : '仅看 P' + selected + ' · 单分区消费延迟曲线')
            + ' · ' + consumptionRangeStart + '–' + consumptionRangeEnd + ' · ' + sampleCount + ' 个采样点</p></div>'
            + '<div class="chart-controls">'
            + '<label class="mini-field"><span>曲线分区</span><select id="consume-partition">' + partitionOptions + '</select></label>'
            + '<label class="mini-field clock"><span>时间</span>'
            + '<input type="time" id="consume-start" step="1" min="00:00:00" max="23:59:59" value="' + consumptionRangeStart + '">'
            + '<em>—</em>'
            + '<input type="time" id="consume-end" step="1" min="00:00:00" max="23:59:59" value="' + consumptionRangeEnd + '">'
            + '</label>'
            + (selected === null
                ? '<label class="switch' + (stats.length <= 8 ? ' is-disabled' : '') + '">'
                    + '<input type="checkbox" id="consume-showall"' + (showAllEffective ? ' checked' : '')
                    + (stats.length <= 8 ? ' disabled' : '') + '>'
                    + '<span class="track"></span>显示全部分区</label>'
                : '')
            + '</div></div>'
            + '<div class="chart-legend">' + legendItems
            + (hiddenCount ? '<span class="legend-item more">+' + hiddenCount + '</span>' : '') + '</div>'
            + '<div class="lag-chart" id="lag-chart"></div>'
            + '</article>';

        renderLagChart(document.getElementById('lag-chart'), series, chartLabels);
    }

    function lagIntervalText() {
        var seconds = LAG_STATUS && LAG_STATUS.intervalSeconds ? Number(LAG_STATUS.intervalSeconds) : 60;
        return seconds >= 60 ? ('每 ' + (seconds / 60) + ' 分钟') : ('每 ' + seconds + ' 秒');
    }

    /** 没有 Lag 明细时的空态：区分“集群没组/组接口不可用”和“还没跑采集”。 */
    function consumptionEmptyHtml(cluster, topics, topic, topicGroups) {
        var topicOptions = topics.map(function (item) {
            return '<option value="' + esc(item.name) + '"' + (item.name === topic.name ? ' selected' : '') + '>'
                + esc(item.name) + '（' + item.partitions + ' 分区）</option>';
        }).join('');
        var groupOptions = topicGroups.map(function (group) {
            return '<option value="' + esc(group.name) + '"' + (group.name === consumptionGroupKey ? ' selected' : '') + '>'
                + esc(group.name) + ' · ' + esc(group.state) + '</option>';
        }).join('') || '<option value="" selected>自动选择主组</option>';

        var title = '该 Topic 还没有 Lag 采集数据';
        var detail = '后台按「采集配置」里的频率抓取 committed offset 与 log end 后写入 kafka_partition_lag；'
            + '刚开启采集时至少要等一个采集周期。';
        if (cluster.snapshotError) {
            title = '消费者组数据不可用，暂时采不到 Lag';
            detail = cluster.snapshotError;
        } else if (cluster.live && !topicGroups.length) {
            detail = '集群当前没有消费者组订阅该 Topic（或消费者都未提交位点）。没有提交位点时无法计算 Lag，'
                + '采集会跳过该 Topic，而不是写入 0。';
        }
        var lastRun = LAG_STATUS && LAG_STATUS.table ? LAG_STATUS.table.lastCollectTime : 0;
        return '<div class="consume-toolbar card">'
            + '<label class="mini-field big"><span>Topic</span><select id="consume-topic">' + topicOptions + '</select></label>'
            + '<label class="mini-field big"><span>消费者组</span><select id="consume-group">' + groupOptions + '</select></label>'
            + '<span class="flex"></span>'
            + '<span class="tag local">' + lagIntervalText() + '抓取入库</span>'
            + '</div>'
            + '<article class="card panel-pad"><div class="empty-state"><b>' + esc(title) + '</b>'
            + '<span>' + esc(detail) + '</span>'
            + '<span class="hint">最近一次全局采集：' + dateTimeText(lastRun)
            + ' · 当前集群：' + esc(cluster.name) + ' · Topic：' + esc(topic.name)
            + ' · 写入表 kafka_partition_lag</span>'
            + '<button class="btn ghost sm" type="button" id="consume-collect">立即采集一次</button>'
            + '</div></article>';
    }

    function syncAdminTabs() {
        Array.prototype.forEach.call(document.querySelectorAll('[data-admin-tab]'), function (button) {
            button.classList.toggle('is-active', button.getAttribute('data-admin-tab') === adminTab);
        });
        ['overview', 'topics', 'groups', 'consumption'].forEach(function (key) {
            document.getElementById('admin-panel-' + key).hidden = key !== adminTab;
        });
    }

    function normalizeBrokers(list) {
        return (list || []).map(function (broker) {
            return {
                id: broker.id,
                host: broker.host,
                port: broker.port || 9092,
                rack: broker.rack || '—',
                leaders: broker.leaders || 0,
                replicas: broker.replicas || 0
            };
        });
    }

    function applyLiveSnapshot(cluster, snapshot) {
        var info = snapshot.cluster || {};
        var counts = snapshot.counts || {};
        cluster.live = true;
        cluster.status = snapshot.status || cluster.status;
        cluster.clusterId = info.kafkaClusterId || cluster.clusterId;
        cluster.controller = info.controllerId || cluster.controller;
        cluster.version = info.version || cluster.version || '—';
        cluster.security = info.security || cluster.security;
        cluster.bootstrap = info.bootstrap || cluster.bootstrap;
        cluster.brokers = normalizeBrokers(info.brokers);
        cluster.topicTotal = Number(counts.topics || 0);
        cluster.partitionTotal = Number(counts.partitions || 0);
        cluster.replicas = Number(counts.replicas || 0);
        cluster.groupTotal = Number(counts.groups || 0);
        cluster.urp = Number(counts.underReplicated || 0);
        cluster.offline = Number(counts.offline || 0);
        cluster.rf = Number(counts.defaultReplicationFactor || cluster.rf || 1);
        cluster.snapshotError = snapshot.error || '';
        cluster.lastSync = Number(snapshot.generatedAt || Date.now());
    }

    /* P7：列表一律“全量下拉”。后端单页上限 500，Topic 可能到千级，
       这里按 total 翻页累加，避免 500 之后静默截断。 */
    function fetchAdminAll(path, pageSize, onDone, onError) {
        var items = [];
        var page = 1;
        var limit = 8;
        function step() {
            var sep = path.indexOf('?') >= 0 ? '&' : '?';
            apiGet(path + sep + 'page=' + page + '&pageSize=' + pageSize, function (data) {
                var batch = data.items || [];
                var total = Number(data.total || 0);
                items = items.concat(batch);
                if (batch.length > 0 && (total > items.length || total === 0) && page < limit) {
                    page += 1;
                    step();
                    return;
                }
                onDone(items, total || items.length);
            }, function (error) {
                if (onError) {
                    onError(error);
                }
            });
        }
        step();
    }

    function loadAdminData(cluster, force) {
        if (!cluster || !API_MODE || !cluster.live) {
            renderAdminPanels();
            return;
        }
        if (cluster._loading) {
            return;
        }
        cluster._loading = true;
        renderAdminPanels();
        var snapshotPath = '/admin/clusters/' + encodeURIComponent(cluster.key) + '/snapshot?refresh=' + (force ? 'true' : 'false');
        apiGet(snapshotPath, function (snapshot) {
            applyLiveSnapshot(cluster, snapshot);
            // 新一轮快照生效，抽屉缓存随之失效，保证明细不落后于快照
            adminDrawerCache = {};
            renderAdminPanels();
            var pending = 2;
            var done = function () {
                pending -= 1;
                if (pending <= 0) {
                    cluster._loading = false;
                    cluster.lastSync = Date.now();
                    markPageUpdated();
                    renderAdminPanels();
                    updateAdminSync();
                }
            };
            fetchAdminAll('/admin/clusters/' + encodeURIComponent(cluster.key) + '/topics?includeInternal=true',
                500, function (items, total) {
                    cluster._allTopics = items;
                    cluster._topicsLoaded = true;
                    cluster.topicTotal = total;
                    done();
                }, function () {
                    cluster._topicsLoaded = true;
                    done();
                });
            fetchAdminAll('/admin/clusters/' + encodeURIComponent(cluster.key) + '/groups',
                500, function (items, total) {
                    cluster._allGroups = items;
                    cluster._groupsLoaded = true;
                    cluster.groupTotal = total;
                    done();
                }, function () {
                    cluster._groupsLoaded = true;
                    done();
                });
        }, function (error) {
            cluster.snapshotError = '快照请求失败：' + error.message;
            cluster._loading = false;
            cluster._topicsLoaded = true;
            cluster._groupsLoaded = true;
            cluster._allTopics = [];
            cluster._allGroups = [];
            renderAdminPanels();
        });
    }

    function renderAdminPanels() {
        renderClusterList();
        renderAdminHeader();
        syncAdminTabs();
        renderAdminOverview();
        renderAdminTopics();
        renderAdminGroups();
        renderAdminConsumption();
        updateAdminSync();
    }

    function renderAdmin() {
        renderAdminPanels();
        loadAdminData(currentCluster(), true);
        startAdminAutoRefresh();
    }

    var adminTimer = null;
    var adminCountdown = 60;

    function updateAdminSync() {
        var cluster = currentCluster();
        var sync = document.getElementById('admin-sync');
        if (sync) {
            if (cluster._loading) {
                sync.textContent = '同步中…';
            } else if (cluster.lastSync) {
                var seconds = Math.max(0, Math.round((Date.now() - cluster.lastSync) / 1000));
                sync.textContent = seconds <= 1 ? '刚刚同步' : (seconds + ' 秒前同步');
            } else {
                sync.textContent = '—';
            }
        }
        var count = document.querySelector('.page-bar .sync .count');
        if (count && !viewAdmin.hidden) {
            count.textContent = String(adminCountdown);
        }
    }

    function startAdminAutoRefresh() {
        stopAdminAutoRefresh();
        adminCountdown = 60;
        updateAdminSync();
        adminTimer = window.setInterval(function () {
            if (viewAdmin.hidden) {
                return;
            }
            adminCountdown -= 1;
            var count = document.querySelector('.page-bar .sync .count');
            if (count) {
                count.textContent = String(Math.max(0, adminCountdown));
            }
            if (adminCountdown <= 0) {
                adminCountdown = 60;
                updateAdminSync();
                // 新一轮刷新前清掉消费页缓存，才能看到最新一轮采集的 Lag 点位
                invalidateApiCache('consumption|');
                // 周期刷新走 60 秒缓存（refresh=false），强制重建只留给进入页面/切集群
                loadAdminData(currentCluster(), false);
            }
        }, 1000);
    }

    function stopAdminAutoRefresh() {
        if (adminTimer) {
            window.clearInterval(adminTimer);
            adminTimer = null;
        }
    }

    /* 概览 / Topic 页的 60 秒自动刷新与倒计时；刷新按钮走同一入口 */
    var pageAutoTimer = null;
    var pageCountdown = 60;

    function updatePageCountdown() {
        var count = document.querySelector('.page-bar .sync .count');
        if (count && viewAdmin.hidden) {
            count.textContent = String(Math.max(0, pageCountdown));
        }
    }

    function markPageUpdated() {
        var el = document.getElementById('page-updated');
        if (!el) {
            return;
        }
        var now = new Date();
        function two(n) {
            return (n < 10 ? '0' : '') + n;
        }
        el.textContent = '更新于 ' + two(now.getHours()) + ':' + two(now.getMinutes()) + ':' + two(now.getSeconds());
    }

    function refreshMonitorView(force) {
        if (!viewTopic.hidden) {
            renderTopic(force);
        } else {
            renderOverview(force);
        }
    }

    function resetPageCountdown() {
        pageCountdown = 60;
        updatePageCountdown();
    }

    function startPageAutoRefresh() {
        stopPageAutoRefresh();
        resetPageCountdown();
        pageAutoTimer = window.setInterval(function () {
            if (document.hidden || !viewAdmin.hidden) {
                return;
            }
            pageCountdown -= 1;
            updatePageCountdown();
            if (pageCountdown <= 0) {
                resetPageCountdown();
                refreshMonitorView(true);
            }
        }, 1000);
    }

    function stopPageAutoRefresh() {
        if (pageAutoTimer) {
            window.clearInterval(pageAutoTimer);
            pageAutoTimer = null;
        }
    }

    /* ---------------- 采集配置：MySQL 连接卡片 ---------------- */
    var mysqlConfig = null;
    var mysqlEditMask = document.getElementById('mysql-edit-mask');
    var mysqlRebuildMask = document.getElementById('mysql-rebuild-mask');

    function mysqlFeedback(text, ok) {
        var el = document.getElementById('mysql-feedback');
        if (!el) {
            return;
        }
        el.hidden = !text;
        el.textContent = text || '';
        el.className = 'hint config-feedback ' + (ok ? 'ok' : 'warn-text');
    }

    function renderMysqlCard(data) {
        if (!data) {
            return;
        }
        mysqlConfig = data;
        document.getElementById('mysql-host').textContent = data.host + ':' + data.port;
        document.getElementById('mysql-version').textContent = data.version ? 'MySQL ' + data.version : '—';
        document.getElementById('mysql-name').textContent = data.name;
        document.getElementById('mysql-username').textContent = data.username;
        var pool = data.pool || {};
        document.getElementById('mysql-pool').textContent =
            (pool.total || 0) + ' 连接 · 空闲 ' + (pool.idle || 0);
        document.getElementById('mysql-schema').textContent =
            'v' + (data.schemaVersion || 0) + ' · ' + (data.tableCount || 0) + ' 张表';
        var status = document.getElementById('mysql-status');
        status.textContent = data.status || '未连接';
        status.className = 'state' + (data.status === '已连接' ? '' : ' off');
    }

    function loadMysqlConfig(callback) {
        if (!API_MODE) {
            if (callback) {
                callback();
            }
            return;
        }
        apiGet('/config/database', function (data) {
            renderMysqlCard(data);
            if (callback) {
                callback();
            }
        });
    }

    function openMysqlEdit() {
        if (!API_MODE) {
            notify('当前没有连接到插件后端，无法编辑配置。');
            return;
        }
        // 后端暂时不可用时也要能打开表单，不能用接口回调来决定是否弹窗
        var data = mysqlConfig || {};
        document.getElementById('mysql-host-input').value = data.host || '';
        document.getElementById('mysql-port-input').value = data.port || 3306;
        document.getElementById('mysql-name-input').value = data.name || '';
        document.getElementById('mysql-user-input').value = data.username || '';
        document.getElementById('mysql-password-input').value = '';
        mysqlFeedback('');
        mysqlEditMask.hidden = false;
    }

    function closeMysqlEdit() {
        mysqlEditMask.hidden = true;
    }

    document.getElementById('mysql-test').addEventListener('click', function () {
        var button = this;
        if (!API_MODE) {
            notify('当前为本地预览模式，未连接后端接口。');
            return;
        }
        button.disabled = true;
        button.textContent = '测试中…';
        apiSend('POST', '/config/database/test', null, function (data) {
            button.disabled = false;
            button.textContent = '测试连接';
            mysqlFeedback(data.message || (data.connected ? '连接成功' : '连接失败'), !!data.connected);
            loadMysqlConfig();
        }, function () {
            button.disabled = false;
            button.textContent = '测试连接';
            mysqlFeedback('连接测试失败，请检查配置', false);
        });
    });

    document.getElementById('mysql-edit').addEventListener('click', openMysqlEdit);
    Array.prototype.forEach.call(document.querySelectorAll('[data-close-mysql]'), function (el) {
        el.addEventListener('click', closeMysqlEdit);
    });
    mysqlEditMask.addEventListener('click', function (event) {
        if (event.target === mysqlEditMask) {
            closeMysqlEdit();
        }
    });

    document.getElementById('mysql-save').addEventListener('click', function () {
        var body = {
            host: document.getElementById('mysql-host-input').value.trim(),
            port: Number(document.getElementById('mysql-port-input').value),
            name: document.getElementById('mysql-name-input').value.trim(),
            username: document.getElementById('mysql-user-input').value.trim()
        };
        var password = document.getElementById('mysql-password-input').value;
        if (password) {
            body.password = password;
        }
        if (!body.host || !body.port || !body.name || !body.username) {
            mysqlFeedback('主机、端口、库名和账号不能为空', false);
            return;
        }
        var button = this;
        button.disabled = true;
        button.textContent = '重连中…';
        apiSend('PUT', '/config/database', body, function (data) {
            button.disabled = false;
            button.textContent = '保存并重连';
            closeMysqlEdit();
            renderMysqlCard(data);
            mysqlFeedback('连接已更新', true);
            reloadBootstrap(renderAdmin);
        }, function () {
            button.disabled = false;
            button.textContent = '保存并重连';
        });
    });

    document.getElementById('mysql-rebuild').addEventListener('click', function () {
        if (!API_MODE) {
            notify('当前为本地预览模式，未连接后端接口。');
            return;
        }
        document.getElementById('mysql-rebuild-name').textContent = (mysqlConfig && mysqlConfig.name) || 'jarboot_kafka_monitor';
        mysqlRebuildMask.hidden = false;
    });
    Array.prototype.forEach.call(document.querySelectorAll('[data-close-rebuild]'), function (el) {
        el.addEventListener('click', function () {
            mysqlRebuildMask.hidden = true;
        });
    });
    mysqlRebuildMask.addEventListener('click', function (event) {
        if (event.target === mysqlRebuildMask) {
            mysqlRebuildMask.hidden = true;
        }
    });
    document.getElementById('mysql-rebuild-confirm').addEventListener('click', function () {
        var button = this;
        button.disabled = true;
        button.textContent = '重建中…';
        apiSend('POST', '/config/database/rebuild', null, function (data) {
            button.disabled = false;
            button.textContent = '确认重建';
            mysqlRebuildMask.hidden = true;
            renderMysqlCard(data);
            mysqlFeedback(data.seeded ? '表结构已重建，并已灌入联调种子数据' : '表结构已重建，等待采集写入', true);
            API_CACHE = Object.create(null);
            API_PENDING = Object.create(null);
            reloadBootstrap(function () {
                renderOverview();
                renderAdmin();
                if (!viewTopic.hidden) {
                    renderTopic();
                }
            });
        }, function () {
            button.disabled = false;
            button.textContent = '确认重建';
        });
    });

    /* ---------------- 采集配置：分区 Lag 采集卡片 ---------------- */
    function invalidateApiCache(prefix) {
        Object.keys(API_CACHE).forEach(function (key) {
            if (key.indexOf(prefix) === 0) {
                delete API_CACHE[key];
            }
        });
    }

    function lagFeedback(text, ok) {
        var el = document.getElementById('lag-feedback');
        if (!el) {
            return;
        }
        el.hidden = !text;
        el.textContent = text || '';
        el.className = 'hint config-feedback ' + (ok ? 'ok' : 'warn-text');
    }

    function renderLagCard(data) {
        if (!data) {
            return;
        }
        LAG_STATUS = data;
        var interval = document.getElementById('lag-interval');
        if (interval) {
            interval.value = String(data.intervalSeconds || 60);
        }
        var mode = document.getElementById('lag-mode');
        if (mode) {
            mode.value = data.mode || 'PRIMARY_PER_TOPIC';
        }
        var state = document.getElementById('lag-state');
        if (state) {
            state.textContent = data.enabled ? (data.running ? '采集中' : '运行中') : '已关闭';
            state.className = 'state' + (!data.enabled ? ' off' : (data.lastError ? ' warn' : ''));
        }
        var table = data.table || {};
        var clusters = data.liveClusters || [];
        var scope = document.getElementById('lag-scope');
        if (scope) {
            scope.textContent = clusters.length
                ? clusters.length + ' 个集群 · ' + fmt(table.lastPartitions || 0) + ' 个分区 · '
                    + fmt(table.lastGroups || 0) + ' 个组'
                : '未配置真实集群';
        }
        var lastRun = data.lastRun || {};
        var rows = document.getElementById('lag-rows');
        if (rows) {
            rows.textContent = (lastRun.samples !== undefined ? fmt(lastRun.samples) : '0') + ' 行 / 次 · 已写入 '
                + fmt(lastRun.rows || 0) + ' 行';
        }
        var capacity = data.capacity || {};
        var capacityEl = document.getElementById('lag-capacity');
        if (capacityEl) {
            if (capacity.rowsPerDay === undefined) {
                capacityEl.textContent = '—';
                capacityEl.className = '';
            } else {
                capacityEl.textContent = capacity.level + ' · ' + fmt(capacity.rowsPerDay) + ' 行/天 · 7 天 '
                    + fmt(capacity.rowsInWindow) + ' 行';
                capacityEl.className = capacity.level === 'DANGER' ? 'warn-text' : '';
            }
        }
        var retention = document.getElementById('lag-retention');
        if (retention) {
            retention.textContent = (data.retentionDays || 7) + ' 天 · 当前 ' + fmt(table.rows || 0) + ' 行';
        }
        var hour = document.getElementById('lag-hour');
        if (hour) {
            hour.textContent = (data.hourRetentionDays || 30) + ' 天';
        }
        var last = document.getElementById('lag-last');
        if (last) {
            last.textContent = dateTimeText(table.lastCollectTime || data.lastRunAt);
        }
        var next = document.getElementById('lag-next');
        if (next) {
            next.textContent = data.enabled && data.nextRunAt ? dateTimeText(data.nextRunAt) : '—';
        }
        lagFeedback(data.lastError || '', !data.lastError);
    }

    function loadLagConfig(callback) {
        if (!API_MODE) {
            if (callback) {
                callback();
            }
            return;
        }
        apiGet('/config/lag', function (data) {
            renderLagCard(data);
            if (callback) {
                callback();
            }
        }, function () {
            lagFeedback('采集配置读取失败，请检查后端日志', false);
        });
    }

    function saveLagConfig() {
        if (!API_MODE) {
            return;
        }
        var interval = Number(document.getElementById('lag-interval').value);
        var mode = document.getElementById('lag-mode').value;
        var currentGroups = LAG_STATUS && LAG_STATUS.table ? Number(LAG_STATUS.table.lastGroups || 0) : 0;
        if (mode === 'ALL_ACTIVE' && currentGroups > 8) {
            var ok = window.confirm('ALL_ACTIVE 会采集全部活跃组，目前约 ' + currentGroups
                + ' 个组，采集行数约为“分区数 × 组数 × 每天次数”。数据量会明显放大，确认切换？');
            if (!ok) {
                document.getElementById('lag-mode').value = LAG_STATUS.mode || 'PRIMARY_PER_TOPIC';
                return;
            }
        }
        function putLagConfig(confirmAllActive) {
            var body = { intervalSeconds: interval, mode: mode };
            if (confirmAllActive) {
                body.confirm = true;
            }
            apiSend('PUT', '/config/lag', body, function (data) {
                renderLagCard(data);
                lagFeedback('采集频率 ' + (interval >= 60 ? interval / 60 + ' 分钟' : interval + ' 秒')
                    + ' · 模式 ' + mode + ' 已生效', true);
                invalidateApiCache('consumption|');
                if (!viewAdmin.hidden) {
                    renderAdminConsumption();
                }
            }, function (error) {
                if (error && error.code === 4005) {
                    // 后端判定 ALL_ACTIVE 的 7 天写入量超阈值，确认后带 confirm 重发
                    if (window.confirm(error.message)) {
                        putLagConfig(true);
                        return;
                    }
                    document.getElementById('lag-mode').value = LAG_STATUS.mode || 'PRIMARY_PER_TOPIC';
                    lagFeedback('已取消切换到 ALL_ACTIVE', false);
                    return;
                }
                lagFeedback('保存失败，配置未生效', false);
            });
        }

        putLagConfig(false);
    }

    document.getElementById('lag-interval').addEventListener('change', saveLagConfig);
    document.getElementById('lag-mode').addEventListener('change', saveLagConfig);
    document.getElementById('lag-collect').addEventListener('click', function () {
        if (!API_MODE) {
            notify('当前为本地预览模式，未连接后端接口。');
            return;
        }
        var button = this;
        button.disabled = true;
        button.textContent = '采集中…';
        apiSend('POST', '/lag/collect', null, function (data) {
            button.disabled = false;
            button.textContent = '立即采集';
            var summary = data && data.busy ? data.message
                : ('本轮写入 ' + fmt((data && data.rows) || 0) + ' 行 · 覆盖 ' + fmt((data && data.clusters) || 0)
                    + ' 个集群 · 耗时 ' + ((data && data.durationMs) || 0) + 'ms');
            lagFeedback(summary + (data && data.error ? (' · ' + data.error) : ''), !(data && data.error));
            invalidateApiCache('consumption|');
            loadLagConfig();
            if (!viewAdmin.hidden) {
                renderAdminConsumption();
            }
        }, function () {
            button.disabled = false;
            button.textContent = '立即采集';
        });
    });

    /* ---------------- Admin 明细抽屉 ---------------- */
    var drawerMask = document.getElementById('drawer-mask');
    // P7：抽屉详情按 cluster+topic/group 缓存 60 秒，快照刷新时整体失效
    var adminDrawerCache = {};
    var adminDrawerSeq = 0;
    var drawerReturnFocus = null;

    function closeDrawer() {
        var wasOpen = !drawerMask.hidden;
        drawerMask.hidden = true;
        adminDrawerSeq += 1;
        if (wasOpen && drawerReturnFocus && typeof drawerReturnFocus.focus === 'function') {
            drawerReturnFocus.focus();
        }
        drawerReturnFocus = null;
    }

    var activeTopic = null;
    var activeTopicDetail = null;

    function drawerCacheKey(kind, name) {
        return currentCluster().key + '|' + kind + '|' + name;
    }

    function readDrawerCache(kind, name) {
        var cached = adminDrawerCache[drawerCacheKey(kind, name)];
        return cached && Date.now() - cached.ts < 60000 ? cached.detail : null;
    }

    function writeDrawerCache(kind, name, detail) {
        adminDrawerCache[drawerCacheKey(kind, name)] = { ts: Date.now(), detail: detail };
    }

    function rememberDrawerFocus() {
        var el = document.activeElement;
        drawerReturnFocus = el && el !== document.body ? el : null;
    }

    function renderDrawerError(message, retry) {
        var body = document.getElementById('drawer-body');
        body.innerHTML = '<div class="empty-state"><b>明细加载失败</b><span>' + esc(message || '接口未返回数据')
            + '</span><button class="btn ghost sm" type="button">重试</button></div>';
        var button = body.querySelector('button');
        if (button) {
            button.addEventListener('click', retry);
        }
    }

    function openTopicDrawer(name) {
        var cluster = currentCluster();
        var topic = expandTopics(cluster).filter(function (item) { return item.name === name; })[0];
        if (!topic) {
            return;
        }
        rememberDrawerFocus();
        activeTopic = topic;
        activeTopicDetail = null;
        renderTopicDrawerBody();
        drawerMask.hidden = false;
        var seq = ++adminDrawerSeq;
        var cached = readDrawerCache('topic', name);
        if (cached) {
            activeTopicDetail = cached;
            renderTopicDrawerBody();
            return;
        }
        if (API_MODE) {
            apiGet('/admin/clusters/' + encodeURIComponent(cluster.key) + '/topics/' + encodeURIComponent(name),
                function (detail) {
                    writeDrawerCache('topic', name, detail);
                    if (seq === adminDrawerSeq && activeTopic && activeTopic.name === name && !drawerMask.hidden) {
                        activeTopicDetail = detail;
                        renderTopicDrawerBody();
                    }
                }, function (error) {
                    if (seq === adminDrawerSeq && activeTopic && activeTopic.name === name && !drawerMask.hidden) {
                        renderDrawerError(error && error.message, function () { openTopicDrawer(name); });
                    }
                });
        }
    }

    function renderTopicDrawerBody() {
        var cluster = currentCluster();
        var topic = activeTopic;
        if (!topic) {
            return;
        }
        var detail = activeTopicDetail;
        var partitionDetails = detail ? detail.partitionDetails : null;
        var partitionCount = detail ? detail.partitions : topic.partitions;
        var rf = detail ? detail.rf : topic.rf;

        document.getElementById('drawer-eyebrow').textContent = 'TOPIC · ' + cluster.name;
        document.getElementById('drawer-title').textContent = topic.name;
        document.getElementById('drawer-meta').innerHTML =
            '<span class="tag node">' + partitionCount + ' 分区</span>'
            + '<span class="tag local">RF ' + rf + '</span>'
            + '<span class="state' + (topic.status ? ' warn' : '') + '">' + esc(topic.status || '正常') + '</span>'
            + '<span class="hint-inline">保留 ' + esc((detail ? detail.retention : topic.retention) || '—') + '</span>';

        if (API_MODE && !detail) {
            document.getElementById('drawer-body').innerHTML =
                '<div class="empty-state"><b>正在加载 Topic 明细</b>'
                + '<p>分区、副本与配置来自 AdminClient，加载完成后自动显示。</p></div>';
            return;
        }

        var partitionRows = '';
        if (partitionDetails) {
            partitionDetails.forEach(function (item) {
                var replicas = item.replicas || [];
                var isr = item.isr || [];
                var underReplicated = isr.length < replicas.length;
                var offline = item.leader === undefined || item.leader === null || item.leader < 0;
                partitionRows += '<tr><td class="num">' + item.partition + '</td>'
                    + '<td class="mono' + (offline ? ' warn-text' : '') + '">'
                    + (offline ? '无 Leader' : 'broker-' + item.leader) + '</td>'
                    + '<td class="mono muted">' + (replicas.length ? replicas.map(function (id) { return 'broker-' + id; }).join(', ') : '—') + '</td>'
                    + '<td class="mono">' + (isr.length ? isr.map(function (id) { return 'broker-' + id; }).join(', ') : '—') + '</td>'
                    + '<td><span class="state' + (underReplicated || offline ? ' warn' : '') + '">'
                    + (offline ? '离线' : (underReplicated ? 'ISR 不足' : '正常')) + '</span></td></tr>';
            });
        } else {
            for (var i = 0; i < partitionCount; i++) {
                var leader = cluster.brokers[i % cluster.brokers.length].id;
                var replicas = [];
                var isr = [];
                for (var r = 0; r < rf; r++) {
                    var broker = cluster.brokers[(i + r) % cluster.brokers.length].id;
                    replicas.push(broker);
                    isr.push(broker);
                }
                var underReplicated = topic.status === '副本不足' && i === 0;
                if (underReplicated) {
                    isr.pop();
                }
                partitionRows += '<tr><td class="num">' + i + '</td><td class="mono">broker-' + leader + '</td>'
                    + '<td class="mono muted">' + replicas.map(function (id) { return 'broker-' + id; }).join(', ') + '</td>'
                    + '<td class="mono">' + isr.map(function (id) { return 'broker-' + id; }).join(', ') + '</td>'
                    + '<td><span class="state' + (underReplicated ? ' warn' : '') + '">'
                    + (underReplicated ? 'ISR 不足' : '正常') + '</span></td></tr>';
            }
        }

        var retentionMs = {
            '1 天': '86400000',
            '3 天': '259200000',
            '7 天': '604800000',
            '30 天': '2592000000',
            '90 天': '7776000000'
        };
        var configs = detail
            ? Object.keys(detail.configs || {}).map(function (key) { return [key, detail.configs[key], '动态']; })
            : [
                ['retention.ms', retentionMs[topic.retention] || '604800000', '动态'],
                ['cleanup.policy', topic.policy, '动态'],
                ['min.insync.replicas', '2', '静态'],
                ['max.message.bytes', '1048576', '默认'],
                ['segment.bytes', '1073741824', '默认'],
                ['compression.type', 'producer', '默认']
            ];
        var configRows = configs.map(function (row) {
            return '<tr><td class="mono">' + esc(row[0]) + '</td><td class="mono">' + esc(row[1]) + '</td>'
                + '<td><span class="policy">' + esc(row[2]) + '</span></td></tr>';
        }).join('');

        document.getElementById('drawer-body').innerHTML =
            '<div class="drawer-kpis">'
            + '<div class="drawer-kpi"><span>分区</span><b>' + partitionCount + '</b></div>'
            + '<div class="drawer-kpi"><span>副本数</span><b>' + rf + '</b></div>'
            + '<div class="drawer-kpi"><span>状态</span><b>' + esc(topic.status || '正常') + '</b></div>'
            + '</div>'
            + '<section class="drawer-section"><h3>分区与副本 <span class="count-pill">全部 ' + partitionCount + '</span></h3>'
            + '<div class="table-wrap scroll-y"><table><colgroup><col style="width:12%"><col style="width:16%"><col style="width:34%">'
            + '<col style="width:26%"><col style="width:12%"></colgroup>'
            + '<thead><tr><th>分区</th><th>Leader</th><th>副本</th><th>ISR</th><th>状态</th></tr></thead>'
            + '<tbody>' + partitionRows + '</tbody></table></div></section>'
            + '<section class="drawer-section"><h3>Topic 配置</h3>'
            + '<div class="table-wrap"><table><colgroup><col style="width:38%"><col style="width:42%"><col style="width:20%"></colgroup>'
            + '<thead><tr><th>配置项</th><th>值</th><th>来源</th></tr></thead>'
            + '<tbody>' + configRows + '</tbody></table></div></section>';
    }

    var activeGroup = null;
    var activeGroupDetail = null;

    function groupLagPlan(group, filter) {
        var topics = groupTopics(group);
        if (!topics.length) {
            return [];
        }
        var base = [0.42, 0.26, 0.16, 0.1, 0.06];
        var shares = topics.map(function (topic, index) {
            return base[index] || 0.05;
        });
        var shareSum = shares.reduce(function (sum, value) { return sum + value; }, 0);
        var topicLags = [];
        var assigned = 0;
        topics.forEach(function (topic, index) {
            var lag = index === topics.length - 1
                ? Math.max(0, group.lag - assigned)
                : Math.round(group.lag * shares[index] / shareSum);
            assigned += lag;
            topicLags.push(lag);
        });
        return topics.filter(function (topic) {
            return filter === 'all' || topic === filter;
        }).map(function (topic) {
            return { topic: topic, lag: topicLags[topics.indexOf(topic)] };
        });
    }

    function renderGroupDrawerBody(filter) {
        var group = activeGroup;
        if (!group) {
            return;
        }
        var cluster = currentCluster();
        var detail = activeGroupDetail;
        if (API_MODE && !detail) {
            document.getElementById('drawer-eyebrow').textContent = 'CONSUMER GROUP · ' + cluster.name;
            document.getElementById('drawer-title').textContent = group.name;
            document.getElementById('drawer-meta').innerHTML =
                '<span class="state' + (group.state === 'Empty' ? ' off' : '') + '">' + esc(group.state) + '</span>'
                + '<span class="tag node">' + group.members + ' 成员</span>'
                + '<span class="hint-inline">Coordinator broker-' + group.coordinator + '</span>';
            document.getElementById('drawer-body').innerHTML =
                '<div class="empty-state"><b>正在加载消费者组明细</b>'
                + '<p>成员、分区分配与 Lag 来自 AdminClient，加载完成后自动显示。</p></div>';
            return;
        }
        var topics = detail ? detail.subscriptions : groupTopics(group);
        var memberCount = detail ? detail.members.length : group.members;
        var selectedLag = detail
            ? detail.lag.filter(function (item) { return filter === 'all' || item.topic === filter; })
                .reduce(function (sum, item) { return sum + item.lag; }, 0)
            : groupLagPlan(group, filter).reduce(function (sum, item) { return sum + item.lag; }, 0);

        document.getElementById('drawer-eyebrow').textContent = 'CONSUMER GROUP · ' + cluster.name;
        document.getElementById('drawer-title').textContent = group.name;
        document.getElementById('drawer-meta').innerHTML =
            '<span class="state' + (group.state === 'Empty' ? ' off' : '') + '">' + esc(group.state) + '</span>'
            + '<span class="tag node">' + memberCount + ' 成员</span>'
            + '<span class="tag local">' + topics.length + ' 订阅 Topic</span>'
            + '<span class="hint-inline">Coordinator broker-' + group.coordinator + '</span>';

        var memberRows = '';
        if (detail) {
            detail.members.forEach(function (member) {
                var assignment = (member.assignments || []).filter(function (item) {
                    return filter === 'all' || item.topic === filter;
                }).map(function (item) {
                    return item.topic + '#' + (item.partitions || []).join(',');
                }).join(' · ');
                memberRows += '<tr><td class="mono break">' + esc(member.memberId) + '</td>'
                    + '<td class="mono muted break">' + esc(member.clientId) + '</td>'
                    + '<td class="mono muted">' + esc(member.host) + '</td>'
                    + '<td class="mono assign">' + esc(assignment || '—') + '</td></tr>';
            });
        } else {
            for (var i = 0; i < memberCount; i++) {
                var assignment = '—';
                if (topics.length && filter === 'all') {
                    assignment = topics[0] + '#' + i + (topics.length > 1 ? ' · +' + (topics.length - 1) + ' Topic' : '');
                } else if (topics.length) {
                    assignment = filter + '#' + i;
                }
                memberRows += '<tr><td class="mono">' + esc(group.name) + '-' + i + '</td>'
                    + '<td class="mono muted">client-' + (1000 + i * 37) + '</td>'
                    + '<td class="mono muted">10.20.8.' + (41 + i) + '</td>'
                    + '<td class="mono assign">' + assignment + '</td></tr>';
            }
        }

        var lagRows = '';
        if (detail) {
            detail.lag.filter(function (item) { return filter === 'all' || item.topic === filter; })
                .forEach(function (item) {
                    lagRows += '<tr><td class="mono">' + esc(item.topic) + '</td>'
                        + '<td class="num">' + item.partition + '</td>'
                        + '<td class="num muted">' + fmt(item.committed) + '</td>'
                        + '<td class="num muted">' + fmt(item.logEnd) + '</td>'
                        + '<td class="num ' + (item.lag > 0 ? 'warn-text' : '') + '">' + fmt(item.lag) + '</td></tr>';
                });
        } else {
            var end = 1284000;
            groupLagPlan(group, filter).forEach(function (item) {
                if (!group.members) {
                    return;
                }
                var shares = filter === 'all' ? [0.65, 0.35] : [0.5, 0.3, 0.2];
                var assigned = 0;
                shares.forEach(function (share, k) {
                    var lag = k === shares.length - 1 ? item.lag - assigned : Math.round(item.lag * share);
                    assigned += lag;
                    end += 1400;
                    lagRows += '<tr><td class="mono">' + esc(item.topic) + '</td>'
                        + '<td class="num">' + k + '</td>'
                        + '<td class="num muted">' + fmt(end - lag) + '</td>'
                        + '<td class="num muted">' + fmt(end) + '</td>'
                        + '<td class="num ' + (lag > 0 ? 'warn-text' : '') + '">' + fmt(lag) + '</td></tr>';
                });
            });
        }

        var options = '<option value="all"' + (filter === 'all' ? ' selected' : '') + '>全部 Topic（' + topics.length + '）</option>'
            + topics.map(function (topic) {
                return '<option value="' + esc(topic) + '"' + (filter === topic ? ' selected' : '') + '>' + esc(topic) + '</option>';
            }).join('');

        document.getElementById('drawer-body').innerHTML =
            '<div class="drawer-kpis">'
            + '<div class="drawer-kpi"><span>成员数</span><b>' + memberCount + '</b></div>'
            + '<div class="drawer-kpi"><span>总 Lag</span><b class="' + (selectedLag > 10000 ? 'warn-text' : '') + '">' + fmt(selectedLag) + '</b></div>'
            + '<div class="drawer-kpi"><span>订阅 Topic</span><b>' + topics.length + '</b></div>'
            + '</div>'
            + '<div class="drawer-tools">'
            + '<label class="mini-field"><span>Topic 筛选</span><select id="group-topic-filter">' + options + '</select></label>'
            + '<span class="hint">成员分配与位点按所选 Topic 过滤</span>'
            + '<span class="flex"></span>'
            + '<span class="count-pill">筛选内 Lag ' + fmt(selectedLag) + '</span>'
            + '</div>'
            + '<section class="drawer-section"><h3>成员与分区分配</h3>'
            + '<div class="table-wrap"><table><colgroup><col style="width:32%"><col style="width:20%"><col style="width:18%"><col style="width:30%"></colgroup>'
            + '<thead><tr><th>Member ID</th><th>Client ID</th><th>Host</th><th>分配分区</th></tr></thead>'
            + '<tbody>' + (memberRows || '<tr><td colspan="4" class="muted">当前没有活跃成员</td></tr>') + '</tbody></table></div></section>'
            + '<section class="drawer-section"><h3>分区消费进度</h3>'
            + '<div class="table-wrap"><table><colgroup><col style="width:34%"><col style="width:12%"><col style="width:18%">'
            + '<col style="width:18%"><col style="width:18%"></colgroup>'
            + '<thead><tr><th>Topic</th><th>分区</th><th>当前 Offset</th><th>Log End</th><th>Lag</th></tr></thead>'
            + '<tbody>' + (lagRows || '<tr><td colspan="5" class="muted">该组当前没有提交位点</td></tr>') + '</tbody></table></div></section>';
    }

    function openGroupDrawer(name) {
        var cluster = currentCluster();
        var group = expandGroups(cluster).filter(function (item) { return item.name === name; })[0];
        if (!group) {
            return;
        }
        rememberDrawerFocus();
        activeGroup = group;
        activeGroupDetail = null;
        renderGroupDrawerBody('all');
        drawerMask.hidden = false;
        var seq = ++adminDrawerSeq;
        var cached = readDrawerCache('group', name);
        if (cached) {
            activeGroupDetail = cached;
            renderGroupDrawerBody('all');
            return;
        }
        if (API_MODE) {
            apiGet('/admin/clusters/' + encodeURIComponent(cluster.key) + '/groups/' + encodeURIComponent(name),
                function (detail) {
                    writeDrawerCache('group', name, detail);
                    if (seq === adminDrawerSeq && activeGroup && activeGroup.name === name && !drawerMask.hidden) {
                        activeGroupDetail = detail;
                        renderGroupDrawerBody('all');
                    }
                }, function (error) {
                    if (seq === adminDrawerSeq && activeGroup && activeGroup.name === name && !drawerMask.hidden) {
                        renderDrawerError(error && error.message, function () { openGroupDrawer(name); });
                    }
                });
        }
    }

    document.getElementById('drawer-body').addEventListener('change', function (event) {
        if (event.target.id === 'group-topic-filter') {
            renderGroupDrawerBody(event.target.value);
        }
    });

    Array.prototype.forEach.call(document.querySelectorAll('[data-close-drawer]'), function (el) {
        el.addEventListener('click', closeDrawer);
    });
    drawerMask.addEventListener('click', function (event) {
        if (event.target === drawerMask) {
            closeDrawer();
        }
    });

    /* 集群列表 / 子 Tab / 行点击 */
    document.getElementById('cluster-list').addEventListener('click', function (event) {
        var item = event.target.closest('[data-cluster]');
        if (!item) {
            return;
        }
        clusterKey = item.getAttribute('data-cluster');
        closeDrawer();
        renderAdmin();
    });

    Array.prototype.forEach.call(document.querySelectorAll('[data-admin-tab]'), function (button) {
        button.addEventListener('click', function () {
            adminTab = button.getAttribute('data-admin-tab');
            syncAdminTabs();
            /* 切换到消费面板时按当前集群与分组重绘一次，避免停留在进入 Admin 那一刻的空/演示状态 */
            if (adminTab === 'consumption') {
                renderAdminConsumption();
            }
        });
    });

    document.getElementById('admin-panel-topics').addEventListener('click', function (event) {
        var row = event.target.closest('[data-topic]');
        if (row) {
            openTopicDrawer(row.getAttribute('data-topic'));
        }
    });

    document.getElementById('admin-panel-groups').addEventListener('click', function (event) {
        var row = event.target.closest('[data-group]');
        if (row) {
            openGroupDrawer(row.getAttribute('data-group'));
        }
    });

    var consumePanel = document.getElementById('admin-panel-consumption');
    consumePanel.addEventListener('change', function (event) {
        if (event.target.id === 'consume-topic') {
            consumptionTopicKey = event.target.value;
            consumptionGroupKey = '';
            consumptionPartitionKey = 'all';
            renderAdminConsumption();
        }
        if (event.target.id === 'consume-group') {
            consumptionGroupKey = event.target.value;
            consumptionPartitionKey = 'all';
            renderAdminConsumption();
        }
        if (event.target.id === 'consume-partition') {
            consumptionPartitionKey = event.target.value;
            renderAdminConsumption();
        }
        if (event.target.id === 'consume-showall') {
            consumptionShowAll = event.target.checked;
            renderAdminConsumption();
        }
        if (event.target.id === 'consume-start' || event.target.id === 'consume-end') {
            var startInput = document.getElementById('consume-start');
            var endInput = document.getElementById('consume-end');
            var nextStart = parseClock(startInput.value, parseClock(consumptionRangeStart, 0));
            var nextEnd = parseClock(endInput.value, parseClock(consumptionRangeEnd, 86399));
            if (nextEnd <= nextStart) {
                if (event.target.id === 'consume-start') {
                    if (nextStart + 60 <= 86399) {
                        nextEnd = nextStart + 60;
                    } else {
                        nextEnd = 86399;
                        nextStart = 86399 - 60;
                    }
                } else if (nextEnd >= 60) {
                    nextStart = nextEnd - 60;
                } else {
                    nextStart = 0;
                    nextEnd = 60;
                }
            }
            consumptionRangeStart = clockText(nextStart, true);
            consumptionRangeEnd = clockText(nextEnd, true);
            renderAdminConsumption();
        }
    });
    consumePanel.addEventListener('click', function (event) {
        if (event.target.id === 'consume-collect') {
            var button = event.target;
            button.disabled = true;
            button.textContent = '采集中…';
            apiSend('POST', '/lag/collect', null, function () {
                invalidateApiCache('consumption|');
                renderAdminConsumption();
            }, function () {
                button.disabled = false;
                button.textContent = '立即采集一次';
            });
            return;
        }
        var row = event.target.closest('[data-consume-partition]');
        if (row) {
            consumptionPartitionKey = row.getAttribute('data-consume-partition');
            renderAdminConsumption();
        }
    });

    var topicFilterTimer = null;
    var groupFilterTimer = null;

    document.getElementById('admin-panel-topics').addEventListener('input', function (event) {
        if (event.target.matches('[data-topic-search]')) {
            // 输入做 120ms 防抖：128 行过滤本身很便宜，但没必要每个按键都跑一遍
            window.clearTimeout(topicFilterTimer);
            topicFilterTimer = window.setTimeout(filterTopicRows, 120);
        }
    });

    document.getElementById('admin-panel-groups').addEventListener('input', function (event) {
        if (event.target.matches('[data-group-search]')) {
            window.clearTimeout(groupFilterTimer);
            groupFilterTimer = window.setTimeout(filterGroupRows, 120);
        }
    });

    document.getElementById('admin-panel-topics').addEventListener('click', function (event) {
        var toggle = event.target.closest('[data-topic-filter]');
        if (toggle) {
            toggle.classList.toggle('is-active');
            filterTopicRows();
        }
    });

    /* 添加 / 编辑 / 删除集群 */
    var clusterMask = document.getElementById('cluster-mask');
    var deleteMask = document.getElementById('delete-mask');
    var editingClusterKey = null;

    var CLUSTER_DEFAULTS = {
        name: 'Hadoop02 测试集群',
        bootstrap: 'hadoop02:9092',
        env: '测试',
        protocol: 'PLAINTEXT',
        mechanism: 'SCRAM-SHA-512',
        username: '',
        password: '',
        truststore: '',
        truststorePass: '',
        timeout: '10 秒'
    };

    function syncProtocolRows() {
        var protocol = document.getElementById('cluster-protocol').value;
        var plain = protocol === 'PLAINTEXT';
        var sasl = protocol.indexOf('SASL') === 0;
        var ssl = protocol.indexOf('SSL') !== -1;
        Array.prototype.forEach.call(clusterMask.querySelectorAll('[data-auth-row]'), function (row) {
            row.hidden = plain;
        });
        Array.prototype.forEach.call(clusterMask.querySelectorAll('[data-sasl-field]'), function (field) {
            field.hidden = !sasl;
        });
        Array.prototype.forEach.call(clusterMask.querySelectorAll('[data-truststore-field]'), function (field) {
            field.hidden = !ssl;
        });
    }

    function openClusterModal(cluster) {
        editingClusterKey = cluster ? cluster.key : null;
        document.getElementById('cluster-modal-title').textContent = cluster ? '编辑 Kafka 集群' : '添加 Kafka 集群';
        document.getElementById('cluster-modal-hint').textContent = cluster
            ? '修改连接信息后重新拉取元数据；集群名称仅影响本地展示。'
            : '连接信息以 AES 密文保存在本机数据库，接口只返回掩码；保存后通过 Admin API 拉取集群、Topic 与消费者组元数据。';
        document.getElementById('cluster-name').value = cluster ? cluster.name : CLUSTER_DEFAULTS.name;
        document.getElementById('cluster-bootstrap').value = cluster ? cluster.bootstrap : CLUSTER_DEFAULTS.bootstrap;
        document.getElementById('cluster-env').value = cluster ? cluster.env : CLUSTER_DEFAULTS.env;
        document.getElementById('cluster-protocol').value = cluster
            ? (cluster.security || 'PLAINTEXT').split(' · ')[0]
            : CLUSTER_DEFAULTS.protocol;
        document.getElementById('cluster-mechanism').value = cluster && (cluster.security || '').indexOf(' · ') > -1
            ? cluster.security.split(' · ')[1]
            : CLUSTER_DEFAULTS.mechanism;
        document.getElementById('cluster-username').value = cluster && cluster.username ? cluster.username : CLUSTER_DEFAULTS.username;
        document.getElementById('cluster-password').value = cluster && cluster.password ? cluster.password : CLUSTER_DEFAULTS.password;
        document.getElementById('cluster-truststore').value = cluster && cluster.truststore ? cluster.truststore : CLUSTER_DEFAULTS.truststore;
        document.getElementById('cluster-truststore-pass').value = cluster && cluster.truststorePassword ? cluster.truststorePassword : CLUSTER_DEFAULTS.truststorePass;
        var timeoutSeconds = cluster && cluster.timeoutMs ? Math.round(cluster.timeoutMs / 1000) : 10;
        document.getElementById('cluster-timeout').value = timeoutSeconds <= 5 ? '5 秒' : (timeoutSeconds >= 30 ? '30 秒' : '10 秒');
        document.getElementById('cluster-test').hidden = true;
        document.getElementById('cluster-submit').textContent = cluster ? '保存修改' : '保存并连接';
        syncProtocolRows();
        clusterMask.hidden = false;
    }

    function clusterFormPayload() {
        var protocol = document.getElementById('cluster-protocol').value;
        var security = protocol === 'PLAINTEXT' || protocol === 'SSL'
            ? protocol
            : protocol + ' · ' + document.getElementById('cluster-mechanism').value;
        var timeoutValue = document.getElementById('cluster-timeout').value;
        var timeoutSeconds = parseInt(timeoutValue, 10);
        return {
            name: document.getElementById('cluster-name').value.trim(),
            bootstrap: document.getElementById('cluster-bootstrap').value.trim(),
            env: document.getElementById('cluster-env').value,
            securityProtocol: protocol,
            security: security,
            username: document.getElementById('cluster-username').value.trim(),
            password: document.getElementById('cluster-password').value,
            truststore: document.getElementById('cluster-truststore').value.trim(),
            truststorePassword: document.getElementById('cluster-truststore-pass').value,
            timeoutMs: (isNaN(timeoutSeconds) ? 10 : timeoutSeconds) * 1000
        };
    }

    function clusterFeedback(text, ok) {
        var box = document.getElementById('cluster-test');
        box.hidden = !text;
        box.className = 'test-result' + (ok ? '' : ' warn');
        box.textContent = text || '';
    }

    function closeClusterModal() {
        clusterMask.hidden = true;
    }

    Array.prototype.forEach.call(document.querySelectorAll('[data-open-cluster]'), function (el) {
        el.addEventListener('click', function () {
            openClusterModal(null);
        });
    });
    Array.prototype.forEach.call(document.querySelectorAll('[data-close-cluster]'), function (el) {
        el.addEventListener('click', closeClusterModal);
    });
    clusterMask.addEventListener('click', function (event) {
        if (event.target === clusterMask) {
            closeClusterModal();
        }
    });

    document.getElementById('cluster-protocol').addEventListener('change', syncProtocolRows);

    document.getElementById('cluster-test-btn').addEventListener('click', function () {
        var button = this;
        var payload = clusterFormPayload();
        if (!payload.bootstrap) {
            clusterFeedback('请先填写 Bootstrap Servers', false);
            return;
        }
        if (!API_MODE) {
            clusterFeedback('预览模式：已模拟连接成功，保存后接入真实 Kafka。', true);
            return;
        }
        button.disabled = true;
        button.textContent = '测试中…';
        clusterFeedback('正在连接 Kafka…', true);
        fetch('/api/jarboot/plugin-kafka/admin/clusters/test', {
            method: 'POST',
            credentials: 'same-origin',
            headers: { Accept: 'application/json', 'Content-Type': 'application/json' },
            body: JSON.stringify(payload)
        }).then(function (response) {
            return response.json().then(function (body) {
                if (!response.ok || !body.success) {
                    throw new Error((body && body.msg) || ('HTTP ' + response.status));
                }
                return body.data;
            });
        }).then(function (data) {
            button.disabled = false;
            button.textContent = '测试连接';
            var text = data.message || '连接成功';
            if (data.warning) {
                text += ' · ' + data.warning;
            }
            clusterFeedback(text, !!data.connected && !data.warning);
        }).catch(function (error) {
            button.disabled = false;
            button.textContent = '测试连接';
            clusterFeedback('连接失败：' + error.message, false);
        });
    });

    document.getElementById('cluster-submit').addEventListener('click', function () {
        var payload = clusterFormPayload();
        if (!payload.name || !payload.bootstrap) {
            clusterFeedback('集群名称和 Bootstrap Servers 不能为空', false);
            return;
        }
        if (API_MODE) {
            if (editingClusterKey) {
                apiSend('PUT', '/admin/clusters/' + encodeURIComponent(editingClusterKey), payload, function () {
                    closeClusterModal();
                    reloadBootstrap(renderAdmin);
                });
                return;
            }
            payload.key = 'cluster-' + Date.now().toString(36);
            payload.rf = 1;
            apiSend('POST', '/admin/clusters', payload, function () {
                clusterKey = payload.key;
                closeClusterModal();
                reloadBootstrap(renderAdmin);
            });
            return;
        }
        if (editingClusterKey) {
            var cluster = CLUSTERS.filter(function (item) { return item.key === editingClusterKey; })[0];
            if (cluster) {
                cluster.name = payload.name || cluster.name;
                cluster.bootstrap = payload.bootstrap || cluster.bootstrap;
                cluster.env = payload.env;
                cluster.security = payload.security;
                cluster.status = cluster.status === '告警' ? '告警' : '健康';
            }
            closeClusterModal();
            renderAdmin();
            return;
        }
        closeClusterModal();
    });

    document.getElementById('admin-refresh').addEventListener('click', function () {
        var cluster = currentCluster();
        if (API_MODE && cluster.live) {
            loadAdminData(cluster, true);
        } else {
            renderAdminPanels();
        }
    });

    document.getElementById('page-refresh').addEventListener('click', function () {
        if (!viewAdmin.hidden) {
            var cluster = currentCluster();
            adminCountdown = 60;
            if (API_MODE && cluster.live) {
                loadAdminData(cluster, true);
            } else {
                renderAdminPanels();
            }
        } else if (!viewConfig.hidden) {
            loadMysqlConfig();
            loadLagConfig();
        } else {
            resetPageCountdown();
            invalidateApiCache('');
            refreshMonitorView(true);
        }
    });

    function openEditCluster() {
        var cluster = currentCluster();
        if (!API_MODE || !cluster.live) {
            openClusterModal(cluster);
            return;
        }
        apiGet('/admin/clusters/' + encodeURIComponent(cluster.key), function (detail) {
            var merged = {};
            Object.keys(cluster).forEach(function (key) { merged[key] = cluster[key]; });
            Object.keys(detail || {}).forEach(function (key) { merged[key] = detail[key]; });
            openClusterModal(merged);
        }, function () {
            openClusterModal(cluster);
        });
    }

    document.getElementById('admin-edit').addEventListener('click', openEditCluster);

    function openDeleteModal() {
        document.getElementById('delete-cluster-name').textContent = currentCluster().name;
        deleteMask.hidden = false;
    }

    document.getElementById('admin-delete').addEventListener('click', openDeleteModal);
    Array.prototype.forEach.call(document.querySelectorAll('[data-close-delete]'), function (el) {
        el.addEventListener('click', function () {
            deleteMask.hidden = true;
        });
    });
    deleteMask.addEventListener('click', function (event) {
        if (event.target === deleteMask) {
            deleteMask.hidden = true;
        }
    });
    document.getElementById('delete-confirm').addEventListener('click', function () {
        if (CLUSTERS.length <= 1) {
            deleteMask.hidden = true;
            return;
        }
        if (API_MODE) {
            apiSend('DELETE', '/admin/clusters/' + encodeURIComponent(clusterKey), null, function () {
                deleteMask.hidden = true;
                closeDrawer();
                reloadBootstrap(renderAdmin);
            });
            return;
        }
        CLUSTERS = CLUSTERS.filter(function (item) { return item.key !== clusterKey; });
        deleteMask.hidden = true;
        closeDrawer();
        clusterKey = CLUSTERS[0].key;
        renderAdmin();
    });

    /* ---------------- 采集配置：监控目录（P6 接线） ---------------- */
    var dirListEl = document.getElementById('dir-list');
    var dirSummaryEl = document.getElementById('dir-summary');
    var dirStateEl = document.getElementById('dir-state');
    var dirFeedbackEl = document.getElementById('dir-feedback');
    var srcIntervalEl = document.getElementById('src-interval');
    var dirTestResultEl = document.getElementById('dir-test-result');
    var dirTestBtn = document.getElementById('dir-test');
    var DIRS = [];
    var SOURCE_SUMMARY = null;
    var dirEditId = null;
    var dirModalType = 'SFTP';
    var configTimer = null;

    function esc(value) {
        return String(value == null ? '' : value).replace(/[&<>"']/g, function (ch) {
            return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[ch];
        });
    }

    function fmtTime(ms) {
        if (!ms) {
            return '—';
        }
        var date = new Date(ms);
        return pad(date.getHours()) + ':' + pad(date.getMinutes()) + ':' + pad(date.getSeconds());
    }

    function delayText(seconds) {
        if (seconds == null || seconds < 0) {
            return '—';
        }
        if (seconds < 60) {
            return seconds + ' 秒';
        }
        if (seconds < 3600) {
            return Math.round(seconds / 60) + ' 分钟';
        }
        return Math.round(seconds / 3600) + ' 小时';
    }

    function dirFeedback(text, ok) {
        if (!dirFeedbackEl) {
            return;
        }
        dirFeedbackEl.hidden = !text;
        dirFeedbackEl.textContent = text || '';
        dirFeedbackEl.className = 'hint config-feedback ' + (ok ? 'ok' : 'warn-text');
    }

    function dirIcon(type) {
        var folder = '<path d="M3 7a2 2 0 0 1 2-2h4l2 2h8a2 2 0 0 1 2 2v8a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2z"/>';
        var remote = '<rect x="3" y="4" width="18" height="6" rx="2"/><rect x="3" y="14" width="18" height="6" rx="2"/>'
            + '<path d="M7 7h.01M7 17h.01"/>';
        return '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"'
            + ' stroke-linecap="round" stroke-linejoin="round">' + (type === 'SFTP' ? remote : folder) + '</svg>';
    }

    function dirState(item) {
        if (!item.enabled) {
            return { text: '已暂停', cls: 'off' };
        }
        var state = item.state || 'IDLE';
        if (state === 'ACTIVE') {
            return { text: '监听中', cls: '' };
        }
        if (state === 'SCANNING') {
            return { text: '扫描中', cls: '' };
        }
        if (state === 'AUTH_FAILED') {
            return { text: '认证失败', cls: 'warn' };
        }
        if (state === 'ERROR') {
            return { text: '异常', cls: 'warn' };
        }
        if (state === 'RETRY') {
            return { text: '重试中', cls: 'warn' };
        }
        return { text: '待扫描', cls: '' };
    }

    function dirCard(item) {
        var state = dirState(item);
        var type = item.type || 'SFTP';
        var tagCls = type === 'SFTP' ? 'sftp' : (type === 'MOUNT' ? 'mount' : 'local');
        var tagText = type === 'SFTP' ? 'SFTP 拉取' : (type === 'MOUNT' ? '共享挂载' : '本地目录');
        var error = item.error
            ? '<span class="warn-text" title="' + esc(item.error) + '">' + esc(String(item.error).slice(0, 60)) + '</span>'
            : '';
        return '<div class="dir' + (item.enabled ? '' : ' is-off') + '" data-dir-id="' + esc(item.id) + '">'
            + '<span class="dir-ico">' + dirIcon(type) + '</span>'
            + '<div>'
            + '<div class="dir-name"><b>' + esc(item.name || item.remoteDir) + '</b>'
            + '<span class="tag ' + tagCls + '">' + tagText + '</span></div>'
            + '<div class="dir-path" title="' + esc(item.describe || item.remoteDir) + '">'
            + esc(item.describe || item.remoteDir) + '</div>'
            + '<div class="dir-meta">'
            + '<span class="state ' + state.cls + '">' + state.text + '</span>'
            + '<span>节点 <b>' + esc(item.nodeId || '—') + '</b></span>'
            + '<span>最近扫描 <b>' + fmtTime(item.lastScanAt) + '</b></span>'
            + '<span>入库 <b>' + fmt(item.inserted || 0) + '</b> 条</span>'
            + '<span>文件 <b>' + fmt(item.files || 0) + '</b></span>'
            + '<span>失败 <b>' + fmt(item.failed || 0) + '</b></span>'
            + error
            + '</div>'
            + '<div class="dir-ops">'
            + '<button class="btn ghost sm" type="button" data-dir-act="test" data-dir-id="' + esc(item.id) + '">测试连接</button>'
            + '<button class="btn ghost sm" type="button" data-dir-act="sync" data-dir-id="' + esc(item.id) + '">立即同步</button>'
            + '</div>'
            + '</div>'
            + '<div class="dir-side">'
            + '<button class="icon-btn" type="button" title="编辑" data-dir-act="edit" data-dir-id="' + esc(item.id) + '">'
            + '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"'
            + ' stroke-linecap="round" stroke-linejoin="round"><path d="M4 20h4l10-10-4-4L4 16z"/><path d="M13.5 6.5l4 4"/></svg></button>'
            + '<button class="icon-btn" type="button" title="' + (item.enabled ? '暂停' : '启用')
            + '" data-dir-act="toggle" data-dir-id="' + esc(item.id) + '">'
            + (item.enabled
                ? '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round"><path d="M9 5v14"/><path d="M15 5v14"/></svg>'
                : '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M8 5l11 7-11 7z"/></svg>')
            + '</button>'
            + '<button class="icon-btn" type="button" title="删除" data-dir-act="delete" data-dir-id="' + esc(item.id) + '">'
            + '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"'
            + ' stroke-linecap="round" stroke-linejoin="round"><path d="M4 7h16"/><path d="M9 7V5h6v2"/>'
            + '<path d="M6 7l1 12h10l1-12"/></svg></button>'
            + '</div>'
            + '</div>';
    }

    function renderSourceSummary(summary) {
        if (!summary) {
            return;
        }
        SOURCE_SUMMARY = summary;
        var total = Number(summary.total || 0);
        var active = Number(summary.active || 0);
        var paused = Number(summary.paused || 0);
        var error = Number(summary.error || 0);
        if (dirSummaryEl) {
            dirSummaryEl.textContent = total
                ? total + ' 个目录 · ' + active + ' 个监听中 · ' + paused + ' 个已暂停'
                    + (error ? ' · ' + error + ' 个异常' : '')
                : '还没有配置监控目录';
        }
        if (dirStateEl) {
            dirStateEl.textContent = error ? error + ' 个异常' : (total ? '扫描线程运行中' : '未配置');
            dirStateEl.className = 'state' + (error ? ' warn' : (total ? '' : ' off'));
        }
        var srcState = document.getElementById('src-state');
        if (srcState) {
            srcState.textContent = error ? error + ' 个异常' : (total ? '正常' : '未配置');
            srcState.className = 'state' + (error ? ' warn' : (total ? '' : ' off'));
        }
        if (srcIntervalEl && summary.scanIntervalSec) {
            srcIntervalEl.value = String(summary.scanIntervalSec);
        }
        var srcDirs = document.getElementById('src-dirs');
        if (srcDirs) {
            srcDirs.textContent = active + ' 启用' + (paused ? ' · ' + paused + ' 暂停' : '');
        }
        var srcFiles = document.getElementById('src-files');
        if (srcFiles) {
            srcFiles.textContent = fmt(summary.files || 0) + ' 个';
        }
        var srcInserted = document.getElementById('src-inserted');
        if (srcInserted) {
            srcInserted.textContent = fmt(summary.inserted || 0) + ' 行';
        }
        var srcLast = document.getElementById('src-last');
        if (srcLast) {
            srcLast.textContent = fmtTime(summary.lastSuccessAt);
        }
        var srcFailed = document.getElementById('src-failed');
        if (srcFailed) {
            srcFailed.textContent = fmt(summary.failed || 0);
            srcFailed.className = summary.failed ? 'warn-text' : 'ok';
        }
    }

    function renderDirectories(data) {
        DIRS = (data && data.items) || [];
        if (dirListEl) {
            dirListEl.innerHTML = DIRS.length
                ? DIRS.map(dirCard).join('')
                : '<p class="hint">业务程序把统计快照写到本机或远程目录后，点上面「添加监控目录」接入；保存后默认暂停，启用后才开始扫描。</p>';
        }
        renderSourceSummary(data);
        renderOverview();
    }

    function loadDirectories(callback) {
        if (!API_MODE) {
            if (dirListEl) {
                dirListEl.innerHTML = '<p class="hint">本地预览模式：这里展示的是静态原型，接入后端后显示真实目录。</p>';
            }
            if (callback) {
                callback();
            }
            return;
        }
        apiGet('/stats/sources', function (data) {
            renderDirectories(data);
            if (callback) {
                callback();
            }
        }, function () {
            dirFeedback('采集状态读取失败，请检查插件后端与 MySQL 连接', false);
        });
    }

    function findDir(id) {
        return DIRS.filter(function (item) { return item.id === id; })[0];
    }

    function setDirType(type) {
        dirModalType = type || 'SFTP';
        Array.prototype.forEach.call(document.querySelectorAll('[data-dir-type]'), function (mode) {
            mode.classList.toggle('is-active', mode.getAttribute('data-dir-type') === dirModalType);
        });
        Array.prototype.forEach.call(document.querySelectorAll('[data-dir-sftp]'), function (field) {
            field.hidden = dirModalType !== 'SFTP';
        });
        syncDirAuth();
    }

    function syncDirAuth() {
        var auth = document.getElementById('dir-auth-input').value;
        var sftp = dirModalType === 'SFTP';
        Array.prototype.forEach.call(document.querySelectorAll('[data-dir-password]'), function (field) {
            field.hidden = !sftp || auth !== 'PASSWORD';
        });
        Array.prototype.forEach.call(document.querySelectorAll('[data-dir-key]'), function (field) {
            field.hidden = !sftp || auth !== 'PRIVATE_KEY';
        });
    }

    function openDirModal(mode, item) {
        if (!API_MODE) {
            notify('当前为本地预览模式，未连接后端接口。');
            return;
        }
        dirEditId = mode === 'edit' && item ? item.id : null;
        document.getElementById('modal-title').textContent = dirEditId ? '编辑监控目录' : '添加监控目录';
        document.getElementById('dir-name-input').value = item ? (item.name || '') : '';
        document.getElementById('dir-node-input').value = item ? (item.nodeId || '') : '';
        document.getElementById('dir-path-input').value = item ? (item.remoteDir || '') : '';
        document.getElementById('dir-host-input').value = item ? (item.host || '') : '';
        document.getElementById('dir-port-input').value = item ? (item.port || 22) : 22;
        document.getElementById('dir-user-input').value = item ? (item.username || '') : '';
        document.getElementById('dir-auth-input').value = item ? (item.authType || 'PASSWORD') : 'PASSWORD';
        document.getElementById('dir-password-input').value = '';
        document.getElementById('dir-password-input').placeholder = dirEditId
            ? '已保存，留空表示不修改' : '保存后接口只返回掩码';
        document.getElementById('dir-key-input').value = item ? (item.privateKeyPath || '') : '';
        document.getElementById('dir-keypass-input').value = '';
        document.getElementById('dir-keypass-input').placeholder = dirEditId
            ? '已保存，留空表示不修改' : '没有可留空';
        document.getElementById('dir-glob-input').value = item ? (item.glob || '*.json') : '*.json';
        document.getElementById('dir-interval-input').value = item && item.scanIntervalSec
            ? String(item.scanIntervalSec) : '0';
        document.getElementById('dir-format-input').value = item ? (item.format || 'AUTO') : 'AUTO';
        document.getElementById('dir-counter-input').value = item ? (item.counterMode || 'CUMULATIVE') : 'CUMULATIVE';
        dirTestResultEl.hidden = true;
        dirTestBtn.hidden = !dirEditId;
        setDirType(item ? item.type : 'SFTP');
        document.getElementById('mask').hidden = false;
    }

    function dirTestFeedback(data) {
        var steps = (data && data.steps) || [];
        var ok = !!(data && data.ok);
        dirTestResultEl.hidden = false;
        dirTestResultEl.className = 'test-result' + (ok ? '' : ' is-bad');
        dirTestResultEl.textContent = (ok ? '连接成功' : '测试未通过') + ' · '
            + (data && data.message ? data.message : '') + (steps.length ? '（' + steps.join('；') + '）' : '');
    }

    function runDirTest(id) {
        dirTestBtn.disabled = true;
        dirTestBtn.textContent = '测试中…';
        apiSend('POST', '/directories/' + encodeURIComponent(id) + '/test', null, function (data) {
            dirTestBtn.disabled = false;
            dirTestBtn.textContent = '测试连接';
            dirTestFeedback(data);
            loadDirectories();
        }, function () {
            dirTestBtn.disabled = false;
            dirTestBtn.textContent = '测试连接';
            dirTestResultEl.hidden = false;
            dirTestResultEl.className = 'test-result is-bad';
            dirTestResultEl.textContent = '测试失败，请检查主机、凭据与目录是否可读';
        });
    }

    function saveDirectory() {
        var body = {
            name: document.getElementById('dir-name-input').value.trim(),
            nodeId: document.getElementById('dir-node-input').value.trim(),
            type: dirModalType,
            remoteDir: document.getElementById('dir-path-input').value.trim(),
            host: document.getElementById('dir-host-input').value.trim(),
            port: Number(document.getElementById('dir-port-input').value) || 22,
            username: document.getElementById('dir-user-input').value.trim(),
            authType: document.getElementById('dir-auth-input').value,
            privateKeyPath: document.getElementById('dir-key-input').value.trim(),
            glob: document.getElementById('dir-glob-input').value.trim() || '*.json',
            scanIntervalSec: Number(document.getElementById('dir-interval-input').value) || 0,
            format: document.getElementById('dir-format-input').value,
            counterMode: document.getElementById('dir-counter-input').value
        };
        // 留空不覆盖已保存的密码/口令
        var password = document.getElementById('dir-password-input').value;
        if (password) {
            body.password = password;
        }
        var keypass = document.getElementById('dir-keypass-input').value;
        if (keypass) {
            body.privateKeyPassphrase = keypass;
        }
        if (!body.name || !body.nodeId || !body.remoteDir) {
            notify('目录名称、节点标识与目录路径都必须填写');
            return;
        }
        if (body.type === 'SFTP' && !body.host) {
            notify('SFTP 目录必须填写主机');
            return;
        }
        var path = dirEditId ? '/directories/' + encodeURIComponent(dirEditId) : '/directories';
        apiSend(dirEditId ? 'PUT' : 'POST', path, body, function () {
            document.getElementById('mask').hidden = true;
            loadDirectories();
            dirFeedback(dirEditId
                ? '目录已更新，下一轮扫描生效'
                : '目录已保存（默认暂停）。请点「测试连接」验证通过后再启用。', true);
        });
    }

    if (dirListEl) {
        dirListEl.addEventListener('click', function (event) {
            var button = event.target.closest('[data-dir-act]');
            if (!button) {
                return;
            }
            var id = button.getAttribute('data-dir-id');
            var act = button.getAttribute('data-dir-act');
            var item = findDir(id);
            if (!item) {
                return;
            }
            if (act === 'edit') {
                openDirModal('edit', item);
                return;
            }
            if (act === 'toggle') {
                apiSend('POST', '/directories/' + encodeURIComponent(id) + '/enable',
                    { enabled: !item.enabled }, function () {
                        loadDirectories();
                        dirFeedback(item.enabled ? '已暂停该目录' : '已启用该目录，下一轮扫描开始读取', true);
                    });
                return;
            }
            if (act === 'test') {
                button.disabled = true;
                apiSend('POST', '/directories/' + encodeURIComponent(id) + '/test', null, function (data) {
                    button.disabled = false;
                    dirFeedback((data.ok ? '连接成功' : '测试未通过') + '：' + (data.message || '')
                        + (data.samplePath ? ' · ' + data.samplePath : ''), !!data.ok);
                }, function () {
                    button.disabled = false;
                });
                return;
            }
            if (act === 'sync') {
                button.disabled = true;
                button.textContent = '同步中…';
                apiSend('POST', '/directories/' + encodeURIComponent(id) + '/sync', null, function (data) {
                    button.disabled = false;
                    button.textContent = '立即同步';
                    dirFeedback('同步完成：' + (data.files || 0) + ' 个文件，写入 ' + (data.inserted || 0) + ' 行'
                        + (data.error ? '，错误：' + data.error : ''), !data.error);
                    loadDirectories();
                }, function () {
                    button.disabled = false;
                    button.textContent = '立即同步';
                });
                return;
            }
            if (act === 'delete') {
                if (!window.confirm('删除目录「' + (item.name || item.remoteDir) + '」？\n已入库的数据与文件游标会保留。')) {
                    return;
                }
                apiSend('DELETE', '/directories/' + encodeURIComponent(id), null, function () {
                    loadDirectories();
                    dirFeedback('目录已删除', true);
                });
            }
        });
    }

    Array.prototype.forEach.call(document.querySelectorAll('[data-dir-type]'), function (mode) {
        mode.addEventListener('click', function () {
            setDirType(mode.getAttribute('data-dir-type'));
        });
    });

    document.getElementById('dir-auth-input').addEventListener('change', syncDirAuth);
    document.getElementById('dir-save').addEventListener('click', saveDirectory);
    dirTestBtn.addEventListener('click', function () {
        if (dirEditId) {
            runDirTest(dirEditId);
        }
    });

    if (srcIntervalEl) {
        srcIntervalEl.addEventListener('change', function () {
            var value = Number(srcIntervalEl.value);
            apiSend('PUT', '/config', { scanIntervalSec: value }, function () {
                var fb = document.getElementById('src-feedback');
                fb.hidden = false;
                fb.className = 'hint config-feedback ok';
                fb.textContent = '全局扫描间隔已改为 ' + value + ' 秒，下一轮扫描生效';
                loadDirectories();
            }, function () {
                loadDirectories();
            });
        });
    }

    var srcRefreshBtn = document.getElementById('src-refresh');
    if (srcRefreshBtn) {
        srcRefreshBtn.addEventListener('click', function () {
            srcRefreshBtn.disabled = true;
            srcRefreshBtn.textContent = '刷新中…';
            var fb = document.getElementById('src-feedback');
            apiSend('POST', '/stats/refresh', null, function (data) {
                srcRefreshBtn.disabled = false;
                srcRefreshBtn.textContent = '立即刷新';
                var summary = data.summary || {};
                fb.hidden = false;
                fb.className = 'hint config-feedback ' + (summary.error ? 'warn-text' : 'ok');
                fb.textContent = '已重扫 ' + (summary.active || 0) + ' 个目录，写入 '
                    + fmt(summary.inserted || 0) + ' 行'
                    + (summary.error ? '，' + summary.error + ' 个目录异常' : '');
                loadDirectories();
            }, function () {
                srcRefreshBtn.disabled = false;
                srcRefreshBtn.textContent = '立即刷新';
                loadDirectories();
            });
        });
    }

    function stopConfigRefresh() {
        if (configTimer) {
            window.clearInterval(configTimer);
            configTimer = null;
        }
    }

    function startConfigRefresh() {
        stopConfigRefresh();
        configTimer = window.setInterval(function () {
            if (viewConfig.hidden) {
                stopConfigRefresh();
                return;
            }
            loadDirectories();
        }, 15000);
    }

    /* ================= 视图切换 ================= */
    var tabs = Array.prototype.slice.call(document.querySelectorAll('[data-tab]'));
    var VIEWS = { overview: viewOverview, admin: viewAdmin, config: viewConfig, topic: viewTopic };

    function showView(name) {
        Object.keys(VIEWS).forEach(function (key) {
            VIEWS[key].hidden = key !== name;
        });
        tabs.forEach(function (tab) {
            var target = tab.getAttribute('data-tab');
            var active = name === 'topic' ? 'overview' : name;
            tab.classList.toggle('is-active', target === active);
        });
        if (name === 'topic') {
            renderTopic();
        }
        if (name === 'admin') {
            stopPageAutoRefresh();
            renderAdmin();
        } else {
            stopAdminAutoRefresh();
        }
        if (name === 'config') {
            stopPageAutoRefresh();
            loadMysqlConfig();
            loadLagConfig();
            loadDirectories();
            startConfigRefresh();
        } else {
            stopConfigRefresh();
        }
        if (name !== 'admin' && name !== 'config') {
            startPageAutoRefresh();
        }
    }

    tabs.forEach(function (tab) {
        tab.addEventListener('click', function () {
            showView(tab.getAttribute('data-tab'));
        });
    });

    Array.prototype.forEach.call(document.querySelectorAll('[data-back-overview]'), function (el) {
        el.addEventListener('click', function (event) {
            event.preventDefault();
            showView('overview');
        });
    });

    document.getElementById('topic-body').addEventListener('click', function (event) {
        var link = event.target.closest('a[data-topic]');
        if (!link) {
            return;
        }
        event.preventDefault();
        topicKey = link.getAttribute('data-topic');
        showView('topic');
    });

    var failFilter = document.getElementById('topic-fail-filter');
    if (failFilter) {
        failFilter.addEventListener('click', function () {
            overviewFailOnly = !overviewFailOnly;
            failFilter.classList.toggle('is-active', overviewFailOnly);
            applyOverviewFailFilter();
        });
    }

    /* ================= 节点（数据源）切换 ================= */
    function syncNodeControls() {
        Array.prototype.forEach.call(document.querySelectorAll('[data-node-select]'), function (select) {
            select.value = nodeKey;
        });
    }

    function setNode(key) {
        if (!NODES[key]) {
            return;
        }
        nodeKey = key;
        syncNodeControls();
        renderOverview();
        renderTopic();
    }

    Array.prototype.forEach.call(document.querySelectorAll('[data-node-select]'), function (select) {
        select.addEventListener('change', function () {
            setNode(select.value);
        });
    });

    document.getElementById('node-track').addEventListener('click', function (event) {
        var segment = event.target.closest('[data-node]');
        if (segment) {
            setNode(segment.getAttribute('data-node'));
        }
    });

    Array.prototype.forEach.call(document.querySelectorAll('.node-all'), function (el) {
        el.addEventListener('click', function () {
            setNode('all');
        });
    });

    /* ================= 时间范围 / 曲线切换 ================= */
    Array.prototype.forEach.call(document.querySelectorAll('[data-range]'), function (button) {
        button.addEventListener('click', function () {
            rangeKey = button.getAttribute('data-range');
            syncRangeButtons();
            renderOverview();
            renderTopic();
        });
    });

    function syncRangeButtons() {
        Array.prototype.forEach.call(document.querySelectorAll('[data-range]'), function (button) {
            button.classList.toggle('is-active', button.getAttribute('data-range') === rangeKey);
        });
    }

    Array.prototype.forEach.call(document.querySelectorAll('[data-series]'), function (button) {
        button.addEventListener('click', function () {
            seriesMode = button.getAttribute('data-series');
            syncSeriesButtons();
            renderOverview();
            renderTopic();
        });
    });

    function syncSeriesButtons() {
        Array.prototype.forEach.call(document.querySelectorAll('[data-series]'), function (button) {
            button.classList.toggle('is-active', button.getAttribute('data-series') === seriesMode);
        });
    }

    /* ================= 弹窗 ================= */
    var mask = document.getElementById('mask');

    Array.prototype.forEach.call(document.querySelectorAll('[data-open-dialog]'), function (button) {
        button.addEventListener('click', function () {
            openDirModal('create');
        });
    });
    Array.prototype.forEach.call(document.querySelectorAll('[data-close-dialog]'), function (button) {
        button.addEventListener('click', function () {
            mask.hidden = true;
        });
    });
    mask.addEventListener('click', function (event) {
        if (event.target === mask) {
            mask.hidden = true;
        }
    });
    document.addEventListener('keydown', function (event) {
        if (event.key === 'Escape') {
            mask.hidden = true;
            clusterMask.hidden = true;
            deleteMask.hidden = true;
            closeDrawer();
        }
    });

    /* ================= 初始化 ================= */
    function initAccessibility() {
        Array.prototype.forEach.call(document.querySelectorAll('th'), function (th) {
            if (!th.getAttribute('scope')) {
                th.setAttribute('scope', 'col');
            }
        });
        Array.prototype.forEach.call(document.querySelectorAll('.chart-box, #chart-topic, #consume-chart'), function (chart) {
            chart.setAttribute('role', 'img');
            if (!chart.getAttribute('aria-label')) {
                chart.setAttribute('aria-label', '监控趋势图，数据同时以表格形式展示');
            }
        });
        Array.prototype.forEach.call(document.querySelectorAll('.icon-btn'), function (button) {
            if (!button.getAttribute('aria-label') && button.getAttribute('title')) {
                button.setAttribute('aria-label', button.getAttribute('title'));
            }
        });
        /* 目录列表等异步渲染会晚于这里插入图标按钮，监听新增节点补 aria-label */
        if (typeof MutationObserver !== 'undefined') {
            new MutationObserver(function () {
                Array.prototype.forEach.call(document.querySelectorAll('.icon-btn'), function (button) {
                    if (!button.getAttribute('aria-label') && button.getAttribute('title')) {
                        button.setAttribute('aria-label', button.getAttribute('title'));
                    }
                });
            }).observe(document.body, { childList: true, subtree: true });
        }
        if (drawerMask) {
            drawerMask.setAttribute('role', 'dialog');
            drawerMask.setAttribute('aria-modal', 'true');
            drawerMask.setAttribute('aria-labelledby', 'drawer-title');
        }
    }

    initAccessibility();
    syncRangeButtons();
    syncSeriesButtons();
    syncNodeControls();
    loadDirectories();
    renderOverview();
    renderTopic();

    if (params.get('dialog') === 'add') {
        openDirModal('create');
    }
    if (params.get('dialog') === 'cluster') {
        openClusterModal(null);
    }
    if (params.get('dialog') === 'cluster-edit') {
        openClusterModal(currentCluster());
    }
    if (params.get('dialog') === 'cluster-delete') {
        openDeleteModal();
    }
    if (params.get('tab') === 'admin' || params.get('admin')) {
        showView('admin');
        if (params.get('drawer') === 'topic') {
            openTopicDrawer(params.get('name') || 'order-events');
        } else if (params.get('drawer') === 'group') {
            openGroupDrawer(params.get('name') || 'order-service');
            if (params.get('groupfilter')) {
                renderGroupDrawerBody(params.get('groupfilter'));
            }
        }
        if (params.get('scroll') === 'topics-bottom') {
            var scrollTopics = function () {
                var topicScroll = document.querySelector('#admin-panel-topics .scroll-y');
                if (topicScroll) {
                    topicScroll.scrollTop = topicScroll.scrollHeight;
                }
            };
            scrollTopics();
            setTimeout(scrollTopics, 400);
        }
    } else if (params.get('topic')) {
        showView('topic');
    } else if (params.get('tab') === 'config') {
        showView('config');
    } else {
        showView('overview');
    }

    /* 主题跟随控制台 iframe */
    window.addEventListener('message', function (event) {
        var data = event.data;
        if (data && data.type === 'jarboot:theme' && (data.theme === 'dark' || data.theme === 'light')) {
            document.documentElement.setAttribute('data-theme', data.theme);
        }
    });
})();


/**
 * Avisos do Portal GEINC (modal, banner e sino).
 *
 * Fechar um aviso (X, "Entendi" ou Esc) tira ele da tela NA HORA e guarda isso no navegador.
 * O registro no servidor vai em segundo plano; se falhar, é reenviado na próxima consulta,
 * sem mostrar o aviso de novo.
 * Usa <dialog> nativo: não depende do modal do Bootstrap nem deixa fundo escuro preso.
 */
(function () {
    'use strict';

    var script = document.currentScript;
    if (!script || !window.fetch) { return; }

    var URL_LISTA = script.getAttribute('data-url-lista');
    var URL_LIDA = script.getAttribute('data-url-lida');
    var INTERVALO_MS = (parseInt(script.getAttribute('data-intervalo'), 10) || 120) * 1000;
    var CHAVE = 'geinc_avisos_' + script.getAttribute('data-usuario');
    var GUARDAR_MS = 90 * 24 * 3600 * 1000;
    var ICONES = { urgente: 'fa-exclamation-triangle', alta: 'fa-exclamation-circle', normal: 'fa-bell' };

    var fechados = {};      // cópia em memória (vale mesmo sem localStorage)
    var pendentes = [];
    var filaModal = [];
    var atual = null;
    var dialogo = null;
    var ultimaConsulta = 0;
    var consultando = false;
    var timer = null;

    // ---------------------------------------------------------- memória do navegador
    function lerFechados() {
        try {
            var salvos = JSON.parse(window.localStorage.getItem(CHAVE)) || {};
            Object.keys(salvos).forEach(function (k) {
                if (Date.now() - salvos[k] < GUARDAR_MS) { fechados[k] = salvos[k]; }
            });
        } catch (e) { /* sem armazenamento: segue só com a memória */ }
    }

    function guardarFechado(chave) {
        lerFechados();
        fechados[chave] = Date.now();
        try { window.localStorage.setItem(CHAVE, JSON.stringify(fechados)); } catch (e) { /* idem */ }
    }

    function aberto(aviso) { return !fechados[aviso.chave]; }

    // ---------------------------------------------------------- servidor
    function registrarLeitura(id) {
        fetch(URL_LIDA.replace(/0$/, id), {
            method: 'POST', keepalive: true, credentials: 'same-origin',
            headers: { 'X-Silent-Request': 'true' }
        }).catch(function () { /* será reenviado na próxima consulta */ });
    }

    function consultar(primeira) {
        if (consultando) { return; }
        consultando = true;
        ultimaConsulta = Date.now();
        fetch(URL_LISTA, { credentials: 'same-origin', headers: { 'X-Silent-Request': 'true' } })
            .then(function (r) {
                if (r.redirected) { window.clearInterval(timer); return null; }  // sessão encerrada
                return r.ok ? r.json() : null;
            })
            .then(function (dados) {
                if (!dados || !dados.notificacoes) { return; }
                lerFechados();
                // Já fechado aqui, mas o servidor não sabe: reenvia sem exibir
                dados.notificacoes.forEach(function (a) { if (!aberto(a)) { registrarLeitura(a.id); } });
                pendentes = dados.notificacoes.filter(aberto);
                // Durante o uso da página, só um aviso urgente abre o modal sozinho
                filaModal = pendentes.filter(function (a) {
                    return a.tipo !== 'banner' && (primeira || a.prioridade === 'urgente');
                });
                atualizar();
            })
            .catch(function () { /* rede indisponível: tenta no próximo ciclo */ })
            .then(function () { consultando = false; });
    }

    // ---------------------------------------------------------- telas
    function elemento(tag, classe, texto) {
        var e = document.createElement(tag);
        if (classe) { e.className = classe; }
        if (texto !== undefined) { e.textContent = texto; }
        return e;
    }

    function botao(classe, texto, acao) {
        var b = elemento('button', classe + ' js-ignore-loading', texto);
        b.type = 'button';
        b.addEventListener('click', function (ev) {
            ev.preventDefault();
            ev.stopPropagation();
            acao();
        });
        return b;
    }

    function titulo(aviso) {
        var t = elemento('div', 'aviso-titulo');
        t.appendChild(elemento('i', 'fas ' + (ICONES[aviso.prioridade] || ICONES.normal)));
        t.appendChild(elemento('span', '', aviso.titulo));
        return t;
    }

    function mensagem(aviso) {
        var m = elemento('div', 'aviso-mensagem');
        m.innerHTML = aviso.mensagem;   // já filtrada pelo servidor (limpar_html)
        return m;
    }

    function criarDialogo() {
        dialogo = elemento('dialog', 'aviso-dialogo');
        dialogo.tabIndex = -1;
        dialogo.setAttribute('aria-label', 'Aviso do portal');
        dialogo.addEventListener('cancel', function (ev) {      // tecla Esc
            ev.preventDefault();
            if (atual && !atual.confirmar) { concluir(atual); }
        });
        dialogo.addEventListener('close', function () {
            // Fechado pelo navegador sem passar pelos botões
            if (!atual) { return; }
            if (atual.confirmar) { dialogo.showModal(); dialogo.focus(); } else { concluir(atual); }
        });
        document.body.appendChild(dialogo);
    }

    function mostrarModal(aviso) {
        if (!dialogo) { criarDialogo(); }
        atual = aviso;
        dialogo.className = 'aviso-dialogo aviso-' + aviso.prioridade;
        dialogo.textContent = '';

        var topo = elemento('div', 'aviso-topo');
        topo.appendChild(titulo(aviso));
        if (!aviso.confirmar) {
            var x = botao('aviso-x', '\u00d7', function () { concluir(aviso); });
            x.setAttribute('aria-label', 'Fechar');
            topo.appendChild(x);
        }
        var rodape = elemento('div', 'aviso-rodape');
        rodape.appendChild(botao('aviso-ok', aviso.confirmar ? 'Li e estou ciente' : 'Entendi',
            function () { concluir(aviso); }));
        var restantes = filaModal.filter(function (a) { return a.chave !== aviso.chave; }).length;
        if (restantes) {
            rodape.appendChild(elemento('small', '', 'Mais ' + restantes + (restantes > 1 ? ' avisos' : ' aviso')));
        }

        dialogo.appendChild(topo);
        dialogo.appendChild(mensagem(aviso));
        dialogo.appendChild(rodape);
        if (!dialogo.open) {
            if (dialogo.showModal) { dialogo.showModal(); } else { dialogo.setAttribute('open', ''); }
        }
        dialogo.focus();    // foco no aviso, não no botão: Enter acidental não fecha
    }

    function esconderModal() {
        atual = null;
        if (dialogo && dialogo.open) {
            if (dialogo.close) { dialogo.close(); } else { dialogo.removeAttribute('open'); }
        }
    }

    function desenharBanners() {
        var area = document.getElementById('avisosBanner');
        if (!area) { return; }
        area.textContent = '';
        pendentes.filter(function (a) { return a.tipo === 'banner'; }).slice(0, 3).forEach(function (aviso) {
            area.appendChild(montarBanner(aviso));
        });
    }

    function montarBanner(aviso) {
        var faixa = elemento('div', 'aviso-banner aviso-' + aviso.prioridade);
        var corpo = elemento('div', 'aviso-banner-corpo');
        corpo.appendChild(titulo(aviso));
        corpo.appendChild(mensagem(aviso));
        faixa.appendChild(corpo);
        var b = aviso.confirmar
            ? botao('aviso-ok', 'Li e estou ciente', function () { concluir(aviso); })
            : botao('aviso-x', '\u00d7', function () { concluir(aviso); });
        if (!aviso.confirmar) { b.setAttribute('aria-label', 'Fechar'); }
        faixa.appendChild(b);
        return faixa;
    }

    function atualizar() {
        document.querySelectorAll('.js-avisos-total').forEach(function (e) {
            e.textContent = pendentes.length > 99 ? '99+' : pendentes.length;
            e.hidden = pendentes.length === 0;
        });
        desenharBanners();
        if (atual && atual.previa) { return; }
        if (atual && filaModal.some(function (a) { return a.chave === atual.chave; })) { return; }
        if (atual && pendentes.some(function (a) { return a.chave === atual.chave; })) { return; }
        if (filaModal.length) { mostrarModal(filaModal[0]); } else { esconderModal(); }
    }

    function concluir(aviso) {
        if (aviso.previa) {
            if (atual === aviso) { esconderModal(); }
            atualizar();
            return;
        }
        guardarFechado(aviso.chave);
        pendentes = pendentes.filter(aberto);
        filaModal = filaModal.filter(aberto);
        if (atual && atual.chave === aviso.chave) { atual = null; }
        atualizar();
        registrarLeitura(aviso.id);
        document.dispatchEvent(new CustomEvent('aviso-lido', { detail: aviso.chave }));
    }

    // ---------------------------------------------------------- uso pelas telas do módulo
    window.AvisosPortal = {
        concluir: function (id, chave) { concluir({ id: id, chave: chave }); },
        previa: function (aviso) {
            aviso.previa = true;
            if (aviso.tipo !== 'banner') { mostrarModal(aviso); return; }
            var area = document.getElementById('avisosBanner');
            var faixa = montarBanner(aviso);
            area.insertBefore(faixa, area.firstChild);
            faixa.scrollIntoView({ block: 'center' });
        }
    };

    // ---------------------------------------------------------- início
    lerFechados();
    timer = window.setInterval(function () {
        if (!document.hidden) { consultar(false); }
    }, INTERVALO_MS);
    document.addEventListener('visibilitychange', function () {
        if (!document.hidden && Date.now() - ultimaConsulta > INTERVALO_MS) { consultar(false); }
    });
    // Fechou em outra aba: some aqui também
    window.addEventListener('storage', function (ev) {
        if (ev.key !== CHAVE) { return; }
        lerFechados();
        pendentes = pendentes.filter(aberto);
        filaModal = filaModal.filter(aberto);
        atualizar();
    });
    // Botão "voltar": a página antiga volta da memória do navegador
    window.addEventListener('pageshow', function (ev) { if (ev.persisted) { consultar(false); } });

    if (document.readyState === 'loading') {
        document.addEventListener('DOMContentLoaded', function () { consultar(true); });
    } else {
        consultar(true);
    }
})();

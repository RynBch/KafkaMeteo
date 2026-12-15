let data = null;
const $ = id => document.getElementById(id);
const fmt = (n, digits = 1) => n == null ? '-' : Number(n).toLocaleString('fr-FR', {maximumFractionDigits: digits});
const escapeText = text => String(text ?? '-').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const selected = rows => rows.filter(r => r.country + '|' + r.city === $('city').value);
const empty = text => '<div class="empty">' + escapeText(text) + '</div>';

function table(id, rows, columns) {
  // les textes issus des messages sont echappes avant leur affichage
  if (!rows.length) { $(id).innerHTML = empty('Aucune donnée disponible pour cette sélection.'); return; }
  $(id).innerHTML = '<div class="tablewrap"><table><thead><tr>' + columns.map(c => '<th>' + escapeText(c[0]) + '</th>').join('') + '</tr></thead><tbody>' + rows.map(row => '<tr>' + columns.map(c => '<td>' + escapeText(typeof c[1] === 'function' ? c[1](row) : row[c[1]]) + '</td>').join('') + '</tr>').join('') + '</tbody></table></div>';
}

function lineChart(id, rows, field, xfield, color, extra = []) {
  // une mesure unique est dessinee comme un point sans inventer une evolution
  const valid = rows.filter(r => Number.isFinite(r[field]));
  if (!valid.length) { $(id).innerHTML = empty('En attente de mesures.'); return; }
  const w = 600, h = 235, left = 43, top = 14, right = 18, bottom = 35;
  const values = valid.flatMap(r => [r[field], ...extra.map(k => r[k])]).filter(Number.isFinite);
  let low = Math.min(...values), high = Math.max(...values);
  const padding = Math.max((high - low) * .12, 1);
  low -= padding; high += padding;
  const x = i => left + (w - left - right) * (valid.length === 1 ? .5 : i / (valid.length - 1));
  const y = v => top + (h - top - bottom) * (1 - (v - low) / (high - low));
  let svg = '';
  for (let i = 0; i < 5; i++) {
    const v = low + (high - low) * i / 4;
    svg += `<line class="gridline" x1="${left}" x2="${w-right}" y1="${y(v)}" y2="${y(v)}"/><text class="axis" x="${left-7}" y="${y(v)+4}" text-anchor="end">${fmt(v)}</text>`;
  }
  if (extra.length === 2) {
    const points = valid.map((r,i) => `${x(i)},${y(r[extra[0]])}`).concat(valid.map((r,i) => `${x(i)},${y(r[extra[1]])}`).reverse());
    svg += `<polygon points="${points.join(' ')}" fill="${color}" opacity=".12"/>`;
  }
  const points = valid.map((r,i) => `${x(i)},${y(r[field])}`).join(' ');
  svg += `<polyline points="${points}" fill="none" stroke="${color}" stroke-width="2"/>`;
  if (valid.length < 30) valid.forEach((r,i) => svg += `<circle cx="${x(i)}" cy="${y(r[field])}" r="3" fill="${color}"><title>${escapeText(r[xfield])} : ${fmt(r[field])}</title></circle>`);
  [0, Math.floor((valid.length-1)/2), valid.length-1].filter((v,i,a) => a.indexOf(v) === i).forEach(i => svg += `<text class="axis" x="${x(i)}" y="${h-10}" text-anchor="middle">${escapeText(String(valid[i][xfield]).slice(0,16).replace('T',' '))}</text>`);
  $(id).innerHTML = `<svg viewBox="0 0 ${w} ${h}" role="img" aria-label="Graphique ${escapeText(field)}">${svg}</svg>`;
}

function bars(id, values) {
  // les valeurs fortes utilisent les couleurs les plus foncees
  if (!values.length) { $(id).innerHTML = empty('Aucune donnée.'); return; }
  const max = Math.max(1, ...values.map(v => v.value));
  const height = Math.max(180, values.length * 29 + 20);
  let svg = '';
  values.forEach((r,i) => {const y = 12 + i * 29; svg += `<text class="axis" x="145" y="${y+13}" text-anchor="end">${escapeText(r.label)}</text><rect x="157" y="${y}" width="${340*r.value/max}" height="18" rx="3" fill="${r.color || '#276782'}"/><text class="axis" x="${165+340*r.value/max}" y="${y+13}">${fmt(r.value,0)}</text>`;});
  $(id).innerHTML = `<svg viewBox="0 0 550 ${height}" role="img" aria-label="Histogramme">${svg}</svg>`;
}

function render() {
  if (!data) return;
  const logs = selected(data.logs), last = logs.at(-1), profiles = selected(data.profiles).sort((a,b) => a.month-b.month);
  const daily = selected(data.daily), anomalies = selected(data.anomalies), records = selected(data.records);
  $('temperature').textContent = last ? fmt(last.temperature) + ' °C' : '-';
  $('wind').textContent = last ? fmt(last.windspeed) + ' m/s' : '-';
  $('observed').textContent = last ? last.event_time.replace('T',' ').slice(0,16) + ' UTC' : 'Aucune mesure reçue';
  $('hours').textContent = fmt(profiles.reduce((s,p) => s+(p.sample_count||0),0),0);
  $('period').textContent = profiles.length ? profiles[0].reference_start.slice(0,4) + ' à ' + profiles[0].reference_end.slice(0,4) + ' · ERA5' : 'Historique en attente';
  $('anomalyCount').textContent = fmt(anomalies.length,0);
  const messages = [...data.errors];
  if (logs.length === 1) messages.push('Une seule mesure courante est disponible : les points seront reliés lorsque de nouvelles observations arriveront.');
  $('notice').hidden = !messages.length; $('notice').textContent = messages.join(' ');
  lineChart('liveTemp', logs, 'temperature', 'event_time', '#b27d37');
  lineChart('liveWind', logs, 'windspeed', 'event_time', '#276782');
  const levelNames = ['level_0','level_1','level_2'];
  const levels = [];
  for (const kind of ['wind','heat']) for (const [i,level] of levelNames.entries()) levels.push({label:(kind==='wind'?'Vent':'Chaleur')+' · niveau '+i,value:logs.filter(r => r[kind+'_alert_level']===level).length,color:['#ccdee8','#639eb7','#173e56'][i]});
  bars('levels', levels);
  table('codes',data.frequent_weather_codes,[['Pays','country'],['Code WMO','weather_code'],['Mesures','count']]);
  table('windows',selected(data.aggregates).sort((a,b) => b.window_start.localeCompare(a.window_start)).slice(0,4),[['Début UTC',r=>r.window_start.replace('T',' ').slice(0,16)],['Mesures','measurements'],['Alertes','total_alerts']]);
  lineChart('historyTemp',daily,'temperature','day','#b27d37'); lineChart('historyWind',daily,'windspeed','day','#276782');
  const titles={hottest_day:'Jour le plus chaud',coldest_day:'Jour le plus froid',strongest_gust:'Rafale maximale',wettest_day:'Jour le plus pluvieux'};
  table('records',records,[['Record',r=>titles[r.record]],['Date','day'],['Valeur',r=>fmt(r.value,2)],['Unité','unit']]);
  lineChart('seasonTemp',profiles,'temp_mean','month','#b27d37',['temp_q25','temp_q75']);
  bars('seasonAlerts',profiles.map(r=>({label:'Mois '+r.month,value:r.any_alert_probability*100})));
  table('profileTable',profiles,[['Mois','month'],['Heures','sample_count'],['Temp. moyenne',r=>fmt(r.temp_mean)+' °C'],['Écart-type',r=>fmt(r.temp_std)],['Vent moyen',r=>fmt(r.wind_mean)+' m/s'],['Contrôle',r=>r.is_valid?'Valide':'À vérifier']]);
  table('anomalyTable',anomalies.slice().reverse(),[['Date UTC',r=>r.event_time.replace('T',' ').slice(0,16)],['Variable','variable'],['Observé',r=>fmt(r.observed_value,2)],['Référence',r=>fmt(r.expected_value,2)],['Type','anomaly_type']]);
  table('checks',Object.entries(data.checks.checks||{}).map(([name,value])=>({name,value})),[['Vérification','name'],['Résultat',r=>r.value?'Réussie':'Échec']]);
  $('status').textContent = data.errors.length ? 'HDFS partiellement indisponible' : 'Connecté à HDFS'; $('status').classList.toggle('good',!data.errors.length);
  $('updated').textContent='Mis à jour à '+new Date(data.updated_at).toLocaleTimeString('fr-FR');
}

async function refresh() {
  try {
    const response = await fetch('/api/dashboard'); if (!response.ok) throw new Error('Données indisponibles');
    data = await response.json(); const previous = $('city').value;
    $('city').replaceChildren(...data.cities.map(r=>{const option=document.createElement('option');option.value=r.country+'|'+r.city;option.textContent=r.city+', '+r.country;return option;}));
    if ([...$('city').options].some(o=>o.value===previous)) $('city').value=previous;
    render();
  } catch (error) { $('status').textContent=error.message; $('status').classList.remove('good'); }
}
$('city').addEventListener('change',render);
document.querySelectorAll('nav button').forEach(button=>button.addEventListener('click',()=>{document.querySelectorAll('nav button').forEach(b=>b.classList.toggle('active',b===button));document.querySelectorAll('.tab').forEach(section=>section.hidden=section.id!==button.dataset.tab);render();}));
refresh(); setInterval(refresh,10000);

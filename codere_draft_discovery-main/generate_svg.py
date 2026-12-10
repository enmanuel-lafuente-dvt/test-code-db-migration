import sys

def get_svg_content():
    svg = """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1600 1060" width="100%" height="100%" style="background:#F8FAFC; font-family:-apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif;">
  <defs>
    <!-- Filtros de sombra -->
    <filter id="card-shadow" x="-4%" y="-4%" width="108%" height="112%" filterUnits="userSpaceOnUse">
      <feDropShadow dx="0" dy="2" stdDeviation="3" flood-color="#0F172A" flood-opacity="0.06"/>
    </filter>
    <filter id="hover-shadow" x="-6%" y="-6%" width="112%" height="116%" filterUnits="userSpaceOnUse">
      <feDropShadow dx="0" dy="4" stdDeviation="6" flood-color="#0F172A" flood-opacity="0.10"/>
    </filter>

    <!-- Marcadores de flechas -->
    <marker id="arrow-blue" viewBox="0 0 10 10" refX="6" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
      <path d="M 0 1 L 8 5 L 0 9 z" fill="#2563EB"/>
    </marker>
    <marker id="arrow-teal" viewBox="0 0 10 10" refX="6" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
      <path d="M 0 1 L 8 5 L 0 9 z" fill="#0D9488"/>
    </marker>
    <marker id="arrow-slate" viewBox="0 0 10 10" refX="6" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
      <path d="M 0 1 L 8 5 L 0 9 z" fill="#64748B"/>
    </marker>
    <marker id="arrow-egress" viewBox="0 0 10 10" refX="6" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
      <path d="M 0 1 L 8 5 L 0 9 z" fill="#EA580C"/>
    </marker>

    <!-- Gradientes -->
    <linearGradient id="gcp-bar" x1="0%" y1="0%" x2="100%" y2="0%">
      <stop offset="0%" stop-color="#4285F4"/>
      <stop offset="33%" stop-color="#EA4335"/>
      <stop offset="66%" stop-color="#FBBC05"/>
      <stop offset="100%" stop-color="#34A853"/>
    </linearGradient>
    <linearGradient id="gold-grad" x1="0%" y1="0%" x2="100%" y2="100%">
      <stop offset="0%" stop-color="#FFFBEB"/>
      <stop offset="100%" stop-color="#FEF3C7"/>
    </linearGradient>
    <linearGradient id="azure-grad" x1="0%" y1="0%" x2="100%" y2="100%">
      <stop offset="0%" stop-color="#EFF6FF"/>
      <stop offset="100%" stop-color="#DBEAFE"/>
    </linearGradient>
  </defs>

  <style>
    .title-main { font-size: 20px; font-weight: 700; fill: #0F172A; }
    .subtitle-main { font-size: 13px; font-weight: 400; fill: #475569; }
    .section-title { font-size: 14px; font-weight: 700; fill: #1E293B; letter-spacing: 0.2px; }
    .section-badge { font-size: 11px; font-weight: 600; fill: #047857; }
    .card-title { font-size: 13px; font-weight: 700; fill: #0F172A; }
    .card-subtitle { font-size: 11px; font-weight: 500; fill: #64748B; }
    .card-detail { font-size: 10px; font-weight: 400; fill: #475569; }
    .pill-text { font-size: 10px; font-weight: 600; text-transform: uppercase; }
  </style>

  <!-- ==================== HEADER ==================== -->
  <g transform="translate(30, 20)">
    <rect x="0" y="0" width="4" height="34" rx="2" fill="url(#gcp-bar)"/>
    <text x="14" y="18" class="title-main">Codere · Arquitectura Objetivo TO-BE (Migración a Google Cloud Platform — Fase 1 Lift &amp; Shift)</text>
    <text x="14" y="34" class="subtitle-main">Desacoplamiento Cómputo/Almacenamiento (Dataproc Serverless + BigQuery) · Orquestación Unificada (Cloud Composer) · Consumo Híbrido en Fabric F64 / Excel</text>
  </g>

  <!-- ==================== BLOQUE 1: FUENTES DE DATOS CONVERGIDAS ==================== -->
  <g transform="translate(30, 68)">
    <!-- Contenedor Amarillo Pálido -->
    <rect x="0" y="0" width="1540" height="155" rx="10" fill="#FFFDF5" stroke="#FDE68A" stroke-width="1.5"/>
    <text x="16" y="22" class="section-title">Orígenes de Datos Conectados (Convergencia Unificada de Apuestas y Sistemas Transaccionales)</text>
    
    <!-- Badge Status SSIS -->
    <rect x="1050" y="8" width="470" height="20" rx="4" fill="#ECFDF5" stroke="#A7F3D0" stroke-width="1"/>
    <text x="1062" y="22" class="section-badge">✓ Fuentes Legacy (CCS y Siebel) integradas en Composer · SSIS comisionado</text>

    <!-- Cards de Orígenes (Fila 1: 4 cards) -->
    <!-- Card 1: CodereID & CABA -->
    <g transform="translate(16, 34)">
      <rect x="0" y="0" width="365" height="52" rx="6" fill="#FFFFFF" stroke="#E2E8F0" filter="url(#card-shadow)"/>
      <circle cx="26" cy="26" r="14" fill="#DBEAFE"/>
      <path d="M 20 20 L 32 20 L 32 22 C 32 24 20 24 20 22 Z M 20 23 L 32 23 L 32 26 C 32 28 20 28 20 26 Z M 20 27 L 32 27 L 32 30 C 32 32 20 32 20 30 Z" fill="#1D4ED8"/>
      <text x="48" y="22" class="card-title">CodereID &amp; CABA</text>
      <text x="48" y="38" class="card-subtitle">Dynamics CRM (ESP, COL, PAN, MEX, ARG)</text>
      <rect x="290" y="8" width="65" height="16" rx="3" fill="#EFF6FF"/>
      <text x="296" y="19" font-size="9" font-weight="600" fill="#1E40AF">AG Lag &lt; 15m</text>
    </g>

    <!-- Card 2: BGT Sportsbook -->
    <g transform="translate(393, 34)">
      <rect x="0" y="0" width="365" height="52" rx="6" fill="#FFFFFF" stroke="#E2E8F0" filter="url(#card-shadow)"/>
      <circle cx="26" cy="26" r="14" fill="#DBEAFE"/>
      <path d="M 19 21 L 33 21 L 33 31 L 19 31 Z" fill="#2563EB"/>
      <text x="48" y="22" class="card-title">BGT Sportsbook (Retail)</text>
      <text x="48" y="38" class="card-subtitle">Madrid, Valencia, Victoria, Viena (~240 jobs)</text>
      <rect x="290" y="8" width="65" height="16" rx="3" fill="#F1F5F9"/>
      <text x="297" y="19" font-size="9" font-weight="600" fill="#475569">Update_Log</text>
    </g>

    <!-- Card 3: Playtech & Yembet -->
    <g transform="translate(770, 34)">
      <rect x="0" y="0" width="365" height="52" rx="6" fill="#FFFFFF" stroke="#E2E8F0" filter="url(#card-shadow)"/>
      <circle cx="26" cy="26" r="14" fill="#CCFBF1"/>
      <path d="M 19 21 L 33 21 L 33 31 L 19 31 Z" fill="#0D9488"/>
      <text x="48" y="22" class="card-title">Playtech / Yembet (MySQL)</text>
      <text x="48" y="38" class="card-subtitle">Casino Online México (Purga en origen a 3 días)</text>
      <rect x="280" y="8" width="75" height="16" rx="3" fill="#FEF2F2"/>
      <text x="286" y="19" font-size="9" font-weight="600" fill="#B91C1C">Purga Crítica</text>
    </g>

    <!-- Card 4: GenBet API -->
    <g transform="translate(1147, 34)">
      <rect x="0" y="0" width="375" height="52" rx="6" fill="#FFFFFF" stroke="#E2E8F0" filter="url(#card-shadow)"/>
      <circle cx="26" cy="26" r="14" fill="#F3E8FF"/>
      <path d="M 21 27 C 19 27 18 25 19 23 C 20 21 22 21 23 21 C 24 19 27 19 28 21 C 30 21 31 22 31 24 C 32 26 31 27 29 27 Z" fill="#7E22CE"/>
      <text x="48" y="22" class="card-title">GenBet API (Sportsbook Online MX)</text>
      <text x="48" y="38" class="card-subtitle">Apuestas web, cuotas y liquidaciones (HTTP)</text>
      <rect x="300" y="8" width="65" height="16" rx="3" fill="#FAF5FF"/>
      <text x="308" y="19" font-size="9" font-weight="600" fill="#6B21A8">REST API</text>
    </g>

    <!-- Cards de Orígenes (Fila 2: 4 cards) -->
    <!-- Card 5: Ficheros CSV / Parquet -->
    <g transform="translate(16, 94)">
      <rect x="0" y="0" width="365" height="52" rx="6" fill="#FFFFFF" stroke="#E2E8F0" filter="url(#card-shadow)"/>
      <circle cx="26" cy="26" r="14" fill="#FEF3C7"/>
      <path d="M 19 19 L 25 19 L 27 22 L 33 22 L 33 31 L 19 31 Z" fill="#D97706"/>
      <text x="48" y="22" class="card-title">Ficheros de Negocio / CSV / Drops</text>
      <text x="48" y="38" class="card-subtitle">Traders, contadores máquinas B, locales</text>
      <rect x="290" y="8" width="65" height="16" rx="3" fill="#FFFBEB"/>
      <text x="298" y="19" font-size="9" font-weight="600" fill="#92400E">SFTP / SMB</text>
    </g>

    <!-- Card 6: Wallet Cosmos DB -->
    <g transform="translate(393, 94)">
      <rect x="0" y="0" width="365" height="52" rx="6" fill="#FFFFFF" stroke="#E2E8F0" filter="url(#card-shadow)"/>
      <circle cx="26" cy="26" r="14" fill="#E0F2FE"/>
      <path d="M 26 18 A 8 8 0 1 0 26 34 A 8 8 0 1 0 26 18 Z" fill="#0284C7"/>
      <text x="48" y="22" class="card-title">Wallet Cosmos DB (NoSQL)</text>
      <text x="48" y="38" class="card-subtitle">Saldos de jugadores y transacciones monetarias</text>
      <rect x="290" y="8" width="65" height="16" rx="3" fill="#F0F9FF"/>
      <text x="300" y="19" font-size="9" font-weight="600" fill="#0369A1">Arqueo 24h</text>
    </g>

    <!-- Card 7: Customer Service (CSS) -->
    <g transform="translate(770, 94)">
      <rect x="0" y="0" width="365" height="52" rx="6" fill="#FFFFFF" stroke="#BBF7D0" stroke-width="1.5" filter="url(#card-shadow)"/>
      <circle cx="26" cy="26" r="14" fill="#DCFCE7"/>
      <path d="M 21 21 L 31 21 L 31 31 L 21 31 Z" fill="#16A34A"/>
      <text x="48" y="22" class="card-title">Customer Service (CCS) &amp; Call Center</text>
      <text x="48" y="38" class="card-subtitle">Incidencias y caídas terminales en salas</text>
      <rect x="280" y="8" width="75" height="16" rx="3" fill="#DCFCE7"/>
      <text x="286" y="19" font-size="9" font-weight="700" fill="#15803D">CONVERGIDO</text>
    </g>

    <!-- Card 8: Siebel Retail -->
    <g transform="translate(1147, 94)">
      <rect x="0" y="0" width="375" height="52" rx="6" fill="#FFFFFF" stroke="#BBF7D0" stroke-width="1.5" filter="url(#card-shadow)"/>
      <circle cx="26" cy="26" r="14" fill="#DCFCE7"/>
      <path d="M 21 21 L 31 21 L 31 31 L 21 31 Z" fill="#16A34A"/>
      <text x="48" y="22" class="card-title">Siebel Retail (Club Codere España)</text>
      <text x="48" y="38" class="card-subtitle">Puntos fidelización, freebets y redenciones</text>
      <rect x="290" y="8" width="75" height="16" rx="3" fill="#DCFCE7"/>
      <text x="296" y="19" font-size="9" font-weight="700" fill="#15803D">CONVERGIDO</text>
    </g>
  </g>

  <!-- Flechas verticales de Orígenes a Conectores GCP -->
  <path d="M 200 223 L 200 258" stroke="#94A3B8" stroke-width="1.5" stroke-dasharray="3,3" marker-end="url(#arrow-slate)"/>
  <path d="M 575 223 L 575 258" stroke="#94A3B8" stroke-width="1.5" stroke-dasharray="3,3" marker-end="url(#arrow-slate)"/>
  <path d="M 950 223 L 950 258" stroke="#94A3B8" stroke-width="1.5" stroke-dasharray="3,3" marker-end="url(#arrow-slate)"/>
  <path d="M 1335 223 L 1335 258" stroke="#94A3B8" stroke-width="1.5" stroke-dasharray="3,3" marker-end="url(#arrow-slate)"/>

  <!-- ==================== BLOQUE 2: GOOGLE CLOUD PLATFORM ==================== -->
  <g transform="translate(30, 260)">
    <!-- Contenedor Principal GCP -->
    <rect x="0" y="0" width="1540" height="540" rx="14" fill="#F8FAFC" stroke="#94A3B8" stroke-width="1.5"/>

    <!-- Encabezado GCP con logo simplificado -->
    <g transform="translate(20, 16)">
      <!-- Google Cloud Logo Dots -->
      <circle cx="8" cy="8" r="5" fill="#4285F4"/>
      <circle cx="20" cy="8" r="5" fill="#EA4335"/>
      <circle cx="32" cy="8" r="5" fill="#FBBC05"/>
      <circle cx="44" cy="8" r="5" fill="#34A853"/>
      <text x="60" y="13" font-size="16" font-weight="700" fill="#0F172A">Google Cloud Platform (GCP) — Plataforma de Datos Analítica Objetivo</text>
    </g>

    <!-- Banner Orquestador Cloud Composer -->
    <g transform="translate(20, 42)">
      <rect x="0" y="0" width="1180" height="34" rx="6" fill="#EFF6FF" stroke="#BFDBFE" stroke-width="1"/>
      <text x="14" y="21" font-size="12" font-weight="700" fill="#1E40AF">Orquestación Central: Google Cloud Composer (Managed Apache Airflow)</text>
      <text x="470" y="21" font-size="11" font-weight="400" fill="#3B82F6">Control de dependencias end-to-end · Micro-batch cada 15 min &amp; Cierre diario (-7h) · DAGs por repositorio</text>
    </g>

    <!-- ================= SUB-BLOQUE: INGESTA / CONECTIVIDAD ================= -->
    <g transform="translate(20, 88)">
      <text x="0" y="-4" font-size="11" font-weight="700" fill="#475569" text-transform="uppercase" letter-spacing="0.5px">Capa de Ingesta &amp; Conectividad Gestionada</text>
      
      <!-- Card Ingesta 1: Dataproc CRM (Reemplazo LHF) -->
      <g transform="translate(0, 8)">
        <rect x="0" y="0" width="225" height="56" rx="6" fill="#FFFFFF" stroke="#E2E8F0" filter="url(#card-shadow)"/>
        <text x="12" y="20" class="card-title">Dataproc CRM Extractor</text>
        <text x="12" y="34" font-size="10" font-weight="600" fill="#0D9488">Reemplazo Lakehouse Fed.</text>
        <text x="12" y="47" font-size="9.5" fill="#64748B">Particionado dinámico JDBC</text>
      </g>

      <!-- Card Ingesta 2: Dataproc JDBC BGT & Playtech -->
      <g transform="translate(238, 8)">
        <rect x="0" y="0" width="225" height="56" rx="6" fill="#FFFFFF" stroke="#E2E8F0" filter="url(#card-shadow)"/>
        <text x="12" y="20" class="card-title">Dataproc JDBC Connectors</text>
        <text x="12" y="34" font-size="10" font-weight="600" fill="#2563EB">BGT &amp; Playtech MySQL</text>
        <text x="12" y="47" font-size="9.5" fill="#64748B">Update_Log &amp; Bloques DER</text>
      </g>

      <!-- Card Ingesta 3: Cloud Run GenBet API -->
      <g transform="translate(476, 8)">
        <rect x="0" y="0" width="225" height="56" rx="6" fill="#FFFFFF" stroke="#E2E8F0" filter="url(#card-shadow)"/>
        <text x="12" y="20" class="card-title">Cloud Run / Cloud Functions</text>
        <text x="12" y="34" font-size="10" font-weight="600" fill="#7C3AED">GenBet REST API Extractor</text>
        <text x="12" y="47" font-size="9.5" fill="#64748B">Payloads JSON a Landing</text>
      </g>

      <!-- Card Ingesta 4: Cloud Storage Landing Receiver -->
      <g transform="translate(714, 8)">
        <rect x="0" y="0" width="225" height="56" rx="6" fill="#FFFFFF" stroke="#E2E8F0" filter="url(#card-shadow)"/>
        <text x="12" y="20" class="card-title">GCS Landing Transfer</text>
        <text x="12" y="34" font-size="10" font-weight="600" fill="#D97706">SFTP / SMB Drops</text>
        <text x="12" y="47" font-size="9.5" fill="#64748B">Disparadores por evento</text>
      </g>

      <!-- Card Ingesta 5: BigQuery Data Transfer Cosmos DB -->
      <g transform="translate(952, 8)">
        <rect x="0" y="0" width="228" height="56" rx="6" fill="#FFFFFF" stroke="#E2E8F0" filter="url(#card-shadow)"/>
        <text x="12" y="20" class="card-title">BQ Data Transfer / Batch</text>
        <text x="12" y="34" font-size="10" font-weight="600" fill="#0284C7">Wallet Cosmos DB Export</text>
        <text x="12" y="47" font-size="9.5" fill="#64748B">Saldos &amp; movimientos online</text>
      </g>
    </g>

    <!-- Flechas hacia el motor Dataproc / Capas Medallion -->
    <path d="M 600 162 L 600 182" stroke="#2563EB" stroke-width="2" marker-end="url(#arrow-blue)"/>

    <!-- ================= SUB-BLOQUE: MOTOR DE CÓMPUTO & CAPAS MEDALLION ================= -->
    <g transform="translate(20, 185)">
      <!-- Caja de Cómputo Elástico Dataproc Serverless -->
      <rect x="0" y="0" width="1180" height="235" rx="10" fill="#FFFFFF" stroke="#BFDBFE" stroke-width="1.5" stroke-dasharray="6,4"/>
      
      <!-- Encabezado de Cómputo -->
      <g transform="translate(16, 14)">
        <rect x="0" y="0" width="26" height="26" rx="4" fill="#EFF6FF"/>
        <text x="8" y="18" font-size="14" fill="#2563EB">⚡</text>
        <text x="36" y="13" font-size="13" font-weight="700" fill="#1E3A8A">Dataproc Serverless for Spark (Cómputo Elástico Bajo Demanda)</text>
        <text x="36" y="27" font-size="11" font-weight="400" fill="#3B82F6">Ejecución del Framework corporativo PySpark de datacore · FinOps: 0€ clústeres siempre activos</text>
      </g>

      <!-- Capas Medallion (5 Cajas Horizontales en Secuencia) -->
      <!-- Capa 1: Landing (GCS) -->
      <g transform="translate(16, 48)">
        <rect x="0" y="0" width="215" height="170" rx="8" fill="#F8FAFC" stroke="#CBD5E1" stroke-width="1"/>
        <rect x="0" y="0" width="215" height="26" rx="8" fill="#F1F5F9"/>
        <text x="12" y="17" font-size="11" font-weight="700" fill="#334155">1. LANDING (GCS)</text>
        <text x="12" y="44" font-size="11" font-weight="700" fill="#0F172A">gs://codere-landing-*</text>
        <text x="12" y="60" font-size="10" font-weight="500" fill="#64748B">Aterrizaje en Crudo</text>
        <line x1="12" y1="70" x2="200" y2="70" stroke="#E2E8F0"/>
        <text x="12" y="86" class="card-detail">• Drops SFTP y SMB</text>
        <text x="12" y="102" class="card-detail">• CSV, JSON, dumps planos</text>
        <text x="12" y="118" class="card-detail">• Ficheros contadores B</text>
        <text x="12" y="134" class="card-detail">• Almacenamiento efímero</text>
        <rect x="12" y="146" width="190" height="16" rx="3" fill="#F1F5F9"/>
        <text x="18" y="157" font-size="9" font-weight="600" fill="#475569">GCS Object Storage</text>
      </g>

      <!-- Flecha 1 -> 2 -->
      <path d="M 235 133 L 250 133" stroke="#2563EB" stroke-width="2" marker-end="url(#arrow-blue)"/>

      <!-- Capa 2: Bronze (GCS) -->
      <g transform="translate(254, 48)">
        <rect x="0" y="0" width="215" height="170" rx="8" fill="#F8FAFC" stroke="#CBD5E1" stroke-width="1"/>
        <rect x="0" y="0" width="215" height="26" rx="8" fill="#F1F5F9"/>
        <text x="12" y="17" font-size="11" font-weight="700" fill="#334155">2. BRONZE (GCS Raw)</text>
        <text x="12" y="44" font-size="11" font-weight="700" fill="#0F172A">gs://codere-bronze-*</text>
        <text x="12" y="60" font-size="10" font-weight="500" fill="#64748B">Parquet Comprimido</text>
        <line x1="12" y1="70" x2="200" y2="70" stroke="#E2E8F0"/>
        <text x="12" y="86" class="card-detail">• Réplica cruda inmutable</text>
        <text x="12" y="102" class="card-detail">• Volumetría histórica 28 TB</text>
        <text x="12" y="118" class="card-detail">• Esquemas tipificados</text>
        <text x="12" y="134" class="card-detail">• Ciclo de vida (OLM 90d)</text>
        <rect x="12" y="146" width="190" height="16" rx="3" fill="#FEF3C7"/>
        <text x="18" y="157" font-size="9" font-weight="600" fill="#B45309">Lifecycle: Nearline / Coldline</text>
      </g>

      <!-- Flecha 2 -> 3 -->
      <path d="M 473 133 L 488 133" stroke="#2563EB" stroke-width="2" marker-end="url(#arrow-blue)"/>

      <!-- Capa 3: Silver (BigQuery) -->
      <g transform="translate(492, 48)">
        <rect x="0" y="0" width="215" height="170" rx="8" fill="#FFFFFF" stroke="#93C5FD" stroke-width="1.5"/>
        <rect x="0" y="0" width="215" height="26" rx="8" fill="#EFF6FF"/>
        <text x="12" y="17" font-size="11" font-weight="700" fill="#1E40AF">3. SILVER (BigQuery)</text>
        <text x="12" y="44" font-size="11" font-weight="700" fill="#1E3A8A">dataset: silver_*</text>
        <text x="12" y="60" font-size="10" font-weight="600" fill="#0D9488">Persistencia Histórica</text>
        <line x1="12" y1="70" x2="200" y2="70" stroke="#E2E8F0"/>
        <text x="12" y="86" class="card-detail">• Espejo ABM anti-purga</text>
        <text x="12" y="102" class="card-detail">• Salvaguarda Playtech (3d)</text>
        <text x="12" y="118" class="card-detail">• Saneamiento &amp; Deduplicado</text>
        <text x="12" y="134" class="card-detail">• Tablas particionadas fecha</text>
        <rect x="12" y="146" width="190" height="16" rx="3" fill="#ECFDF5"/>
        <text x="18" y="157" font-size="9" font-weight="600" fill="#047857">BigQuery Native Storage</text>
      </g>

      <!-- Flecha 3 -> 4 -->
      <path d="M 711 133 L 726 133" stroke="#2563EB" stroke-width="2" marker-end="url(#arrow-blue)"/>

      <!-- Capa 4: Silver Staging (BigQuery) -->
      <g transform="translate(730, 48)">
        <rect x="0" y="0" width="215" height="170" rx="8" fill="#FFFFFF" stroke="#93C5FD" stroke-width="1.5"/>
        <rect x="0" y="0" width="215" height="26" rx="8" fill="#EFF6FF"/>
        <text x="12" y="17" font-size="11" font-weight="700" fill="#1E40AF">4. SILVER STG (BigQuery)</text>
        <text x="12" y="44" font-size="11" font-weight="700" fill="#1E3A8A">dataset: silver_staging_*</text>
        <text x="12" y="60" font-size="10" font-weight="600" fill="#6366F1">Buffer Técnico Recálculo</text>
        <line x1="12" y1="70" x2="200" y2="70" stroke="#E2E8F0"/>
        <text x="12" y="86" class="card-detail">• Pipeline 11 pasos tickets</text>
        <text x="12" y="102" class="card-detail">• Regeneración de históricos</text>
        <text x="12" y="118" class="card-detail">• Cruces complejos multi-país</text>
        <text x="12" y="134" class="card-detail">• Homologación BGT-GenBet</text>
        <rect x="12" y="146" width="190" height="16" rx="3" fill="#EEF2FF"/>
        <text x="18" y="157" font-size="9" font-weight="600" fill="#4338CA">core.master_data Staging</text>
      </g>

      <!-- Flecha 4 -> 5 -->
      <path d="M 949 133 L 964 133" stroke="#2563EB" stroke-width="2" marker-end="url(#arrow-blue)"/>

      <!-- Capa 5: Gold (BigQuery) -->
      <g transform="translate(968, 48)">
        <rect x="0" y="0" width="195" height="170" rx="8" fill="url(#gold-grad)" stroke="#F59E0B" stroke-width="1.5"/>
        <rect x="0" y="0" width="195" height="26" rx="8" fill="#FDE68A"/>
        <text x="10" y="17" font-size="11" font-weight="700" fill="#78350F">5. GOLD (BigQuery)</text>
        <text x="10" y="44" font-size="11" font-weight="700" fill="#92400E">gold_products_*</text>
        <text x="10" y="60" font-size="10" font-weight="700" fill="#B45309">INMUTABILIDAD SOX</text>
        <line x1="10" y1="70" x2="185" y2="70" stroke="#FCD34D"/>
        <text x="10" y="86" class="card-detail">• Modelo Kimball: fact_* / dim_*</text>
        <text x="10" y="102" class="card-detail">• Bicalendario (-7h negocio)</text>
        <text x="10" y="118" class="card-detail">• Reparto ponderado tickets</text>
        <text x="10" y="134" class="card-detail">• Vistas semánticas auditadas</text>
        <rect x="10" y="146" width="175" height="16" rx="3" fill="#FEF3C7"/>
        <text x="16" y="157" font-size="9" font-weight="700" fill="#B45309">Base del Cubo de Producto</text>
      </g>
    </g>

    <!-- ================= SUB-BLOQUE: ACELERACIÓN & CONTROL DE EGRESS ================= -->
    <g transform="translate(20, 435)">
      <rect x="0" y="0" width="1180" height="85" rx="8" fill="#FFF7ED" stroke="#FDBA74" stroke-width="1.5"/>
      <g transform="translate(16, 16)">
        <circle cx="16" cy="16" r="14" fill="#FED7AA"/>
        <text x="9" y="21" font-size="14" fill="#C2410C">⚡</text>
        <text x="40" y="16" font-size="13" font-weight="700" fill="#9A3412">BigQuery BI Engine &amp; Vistas Pre-agregadas (Mitigación Activa de Network Egress)</text>
        <text x="40" y="34" font-size="11.5" font-weight="400" fill="#C2410C">Aceleración en memoria caché de subconjuntos de datos calientes · Respuestas sub-segundo para consultas DAX / DirectQuery</text>
        <text x="40" y="52" font-size="10.5" font-weight="500" fill="#7C2D12">Control FinOps: Reduce en más del 80% el volumen de bytes escaneados y transferidos fuera de Google Cloud hacia Azure Fabric</text>
      </g>
    </g>

    <!-- ================= SUB-BLOQUE DERECHO: SEGURIDAD, IAM & GOBERNANZA ================= -->
    <g transform="translate(1220, 42)">
      <rect x="0" y="0" width="300" height="478" rx="10" fill="#FFFFFF" stroke="#CBD5E1" stroke-width="1.5"/>
      
      <!-- Título Gobernanza -->
      <g transform="translate(16, 18)">
        <text x="0" y="0" font-size="13" font-weight="700" fill="#0F172A">Seguridad &amp; Gobernanza GCP</text>
        <text x="0" y="16" font-size="10" font-weight="400" fill="#64748B">Políticas transversales de plataforma</text>
      </g>

      <!-- Card 1: Google Secret Manager -->
      <g transform="translate(16, 46)">
        <rect x="0" y="0" width="268" height="74" rx="6" fill="#F8FAFC" stroke="#E2E8F0"/>
        <circle cx="22" cy="24" r="12" fill="#FEF3C7"/>
        <text x="16" y="29" font-size="13" fill="#D97706">🔑</text>
        <text x="42" y="22" class="card-title">Google Secret Manager</text>
        <text x="42" y="38" font-size="10" font-weight="600" fill="#B45309">Reemplazo Azure Key Vault</text>
        <text x="14" y="58" class="card-detail">Cadenas JDBC, API keys y tokens cifrados sin credenciales en código</text>
      </g>

      <!-- Card 2: Cloud IAM & Workload Identity -->
      <g transform="translate(16, 130)">
        <rect x="0" y="0" width="268" height="88" rx="6" fill="#F8FAFC" stroke="#E2E8F0"/>
        <circle cx="22" cy="24" r="12" fill="#DBEAFE"/>
        <text x="16" y="29" font-size="13" fill="#2563EB">🛡️</text>
        <text x="42" y="22" class="card-title">Cloud IAM &amp; WIF</text>
        <text x="42" y="38" font-size="10" font-weight="600" fill="#1D4ED8">Workload Identity Federation</text>
        <text x="14" y="58" class="card-detail">Autenticación segura Fabric &lt;--&gt; BigQuery</text>
        <text x="14" y="74" class="card-detail font-weight-bold" fill="#B91C1C">PROHIBIDO uso de claves JSON en puestos</text>
      </g>

      <!-- Card 3: Google Dataplex -->
      <g transform="translate(16, 228)">
        <rect x="0" y="0" width="268" height="84" rx="6" fill="#F8FAFC" stroke="#E2E8F0"/>
        <circle cx="22" cy="24" r="12" fill="#DCFCE7"/>
        <text x="16" y="29" font-size="13" fill="#16A34A">🌐</text>
        <text x="42" y="22" class="card-title">Google Dataplex</text>
        <text x="42" y="38" font-size="10" font-weight="600" fill="#15803D">Catálogo, Linaje &amp; Calidad</text>
        <text x="14" y="58" class="card-detail">Descubrimiento automático de metadatos</text>
        <text x="14" y="72" class="card-detail">Trazabilidad técnica y auditoría SOX</text>
      </g>

      <!-- Card 4: Protocolo Good to Go -->
      <g transform="translate(16, 322)">
        <rect x="0" y="0" width="268" height="140" rx="6" fill="#F0FDF4" stroke="#86EFAC"/>
        <text x="12" y="20" font-size="11" font-weight="700" fill="#166534">CRITERIOS GOOD TO GO (PROD)</text>
        <text x="12" y="38" class="card-detail font-weight-bold">1. 100% Jobs verdes Dataproc/BQ</text>
        <text x="12" y="54" class="card-detail font-weight-bold">2. Coincidencia exacta de row counts</text>
        <text x="12" y="70" class="card-detail font-weight-bold">3. Paridad métrica KPIs (cero discrepancia)</text>
        <text x="12" y="86" class="card-detail font-weight-bold">4. Cumplimiento de SLAs de ejecución</text>
        <text x="12" y="102" class="card-detail font-weight-bold">5. Control FinOps de costes &amp; egress</text>
        <text x="12" y="118" class="card-detail font-weight-bold">6. Cierre de auditoría de seguridad SOX</text>
      </g>
    </g>
  </g>

  <!-- ==================== CONECTOR CENTRAL INTER-CLOUD (GCP -> AZURE) ==================== -->
  <g transform="translate(30, 804)">
    <path d="M 600 0 L 600 24" stroke="#EA580C" stroke-width="3" marker-end="url(#arrow-egress)"/>
    <rect x="420" y="4" width="360" height="20" rx="10" fill="#EA580C"/>
    <text x="432" y="18" font-size="10" font-weight="700" fill="#FFFFFF">CONEXIÓN NATIVA DIRECTQUERY · EGRESS CONTROLADO</text>
  </g>

  <!-- ==================== BLOQUE 3: CONSUMO & EXPLOTACIÓN EN AZURE ==================== -->
  <g transform="translate(30, 832)">
    <!-- Contenedor Azure / Consumo -->
    <rect x="0" y="0" width="1540" height="195" rx="14" fill="#F0FDF4" stroke="#86EFAC" stroke-width="1.5"/>

    <!-- Encabezado Azure -->
    <g transform="translate(20, 16)">
      <!-- Azure Blue Logo -->
      <path d="M 6 18 L 16 4 L 23 15 L 14 18 Z M 16 19 L 26 5 L 32 18 Z" fill="#0078D4"/>
      <text x="42" y="14" font-size="16" font-weight="700" fill="#0F172A">Microsoft Azure — Explotación Analítica Corporativa &amp; Business Intelligence</text>
      <text x="660" y="14" font-size="12" font-weight="500" fill="#047857">✓ Preservación del 100% de la experiencia de usuario y modelos semánticos</text>
    </g>

    <!-- Componentes de Consumo (Fila Horizontal) -->
    <!-- Card 1: Microsoft Fabric F64 / Cubo de Producto -->
    <g transform="translate(20, 38)">
      <rect x="0" y="0" width="460" height="138" rx="8" fill="#FFFFFF" stroke="#93C5FD" stroke-width="1.5" filter="url(#card-shadow)"/>
      <rect x="0" y="0" width="460" height="28" rx="8" fill="#EFF6FF"/>
      <text x="14" y="19" font-size="12" font-weight="700" fill="#1E40AF">Microsoft Fabric (Capacidad F64) — Cubo de Producto</text>
      
      <text x="14" y="48" font-size="11" font-weight="700" fill="#0F172A">Modelo Semántico Corporativo Unificado (Analysis Services)</text>
      <text x="14" y="66" class="card-detail">• 5 Ejes integrados: Retail, Online, Customer Service, Alertas y Club Codere</text>
      <text x="14" y="82" class="card-detail">• Medidas DAX inmutables (YTD, GGR, Gross Win, Arqueos, Premios)</text>
      <text x="14" y="98" class="card-detail">• Modo DirectQuery nativo apuntando a Google BigQuery</text>
      <rect x="14" y="110" width="432" height="18" rx="4" fill="#FEF3C7"/>
      <text x="24" y="123" font-size="9.5" font-weight="700" fill="#92400E">Cumplimiento SOX estricto: Fórmulas y definiciones métricas congeladas</text>
    </g>

    <!-- Flecha Fabric -> Informes / Excel -->
    <path d="M 485 107 L 515 107" stroke="#2563EB" stroke-width="2" marker-end="url(#arrow-blue)"/>

    <!-- Card 2: Informes Power BI -->
    <g transform="translate(520, 38)">
      <rect x="0" y="0" width="250" height="138" rx="8" fill="#FFFFFF" stroke="#CBD5E1" stroke-width="1" filter="url(#card-shadow)"/>
      <circle cx="26" cy="24" r="14" fill="#FEF3C7"/>
      <text x="20" y="29" font-size="14" fill="#D97706">📊</text>
      <text x="48" y="22" class="card-title">Informes Power BI</text>
      <text x="48" y="38" font-size="10.5" font-weight="500" fill="#64748B">Dashboards Corporativos</text>
      <line x1="14" y1="52" x2="236" y2="52" stroke="#E2E8F0"/>
      <text x="14" y="72" class="card-detail">• Cuadros de mando ejecutivos</text>
      <text x="14" y="90" class="card-detail">• Informes de seguimiento retail</text>
      <text x="14" y="108" class="card-detail">• Monitorización online tiempo real</text>
      <text x="14" y="126" class="card-detail">• Live Connection al modelo Fabric</text>
    </g>

    <!-- Flecha Power BI -> Excel -->
    <path d="M 775 107 L 805 107" stroke="#2563EB" stroke-width="2" marker-end="url(#arrow-blue)"/>

    <!-- Card 3: Microsoft Excel & DAX Studio -->
    <g transform="translate(810, 38)">
      <rect x="0" y="0" width="270" height="138" rx="8" fill="#FFFFFF" stroke="#CBD5E1" stroke-width="1" filter="url(#card-shadow)"/>
      <circle cx="26" cy="24" r="14" fill="#DCFCE7"/>
      <text x="20" y="29" font-size="14" fill="#16A34A">📈</text>
      <text x="48" y="22" class="card-title">Excel &amp; DAX Studio</text>
      <text x="48" y="38" font-size="10.5" font-weight="500" fill="#64748B">Tablas Dinámicas &amp; Diagnóstico</text>
      <line x1="14" y1="52" x2="256" y2="52" stroke="#E2E8F0"/>
      <text x="14" y="72" class="card-detail">• Conexión "Analyze in Excel"</text>
      <text x="14" y="90" class="card-detail">• Consultas tabulares sin escribir SQL</text>
      <text x="14" y="108" class="card-detail">• Liquidación de socios y proveedores</text>
      <text x="14" y="126" class="card-detail">• Cero cambio de operativa diaria</text>
    </g>

    <!-- Flecha Excel -> Usuarios Negocio -->
    <path d="M 1085 107 L 1115 107" stroke="#0D9488" stroke-width="2" marker-end="url(#arrow-teal)"/>

    <!-- Card 4: Usuarios de Negocio -->
    <g transform="translate(1120, 38)">
      <rect x="0" y="0" width="220" height="138" rx="8" fill="#FFFFFF" stroke="#0D9488" stroke-width="1.5" filter="url(#card-shadow)"/>
      <circle cx="26" cy="24" r="14" fill="#CCFBF1"/>
      <text x="20" y="29" font-size="14" fill="#0D9488">👥</text>
      <text x="48" y="22" class="card-title">Usuarios Negocio</text>
      <text x="48" y="38" font-size="10.5" font-weight="700" fill="#0F766E">190 – 200 Usuarios</text>
      <line x1="14" y1="52" x2="206" y2="52" stroke="#E2E8F0"/>
      <text x="14" y="72" class="card-detail">• Traders de Apuestas</text>
      <text x="14" y="90" class="card-detail">• Control de Gestión</text>
      <text x="14" y="108" class="card-detail">• Equipo de Finanzas</text>
      <text x="14" y="126" class="card-detail">• Operaciones de Salas</text>
    </g>

    <!-- Card 5: Identidad Entra ID -->
    <g transform="translate(1350, 38)">
      <rect x="0" y="0" width="170" height="138" rx="8" fill="#FFFFFF" stroke="#CBD5E1" stroke-width="1" filter="url(#card-shadow)"/>
      <circle cx="24" cy="24" r="14" fill="#EFF6FF"/>
      <path d="M 24 14 L 32 24 L 24 34 L 16 24 Z" fill="#0078D4"/>
      <text x="46" y="22" font-size="12" font-weight="700" fill="#0F172A">Entra ID</text>
      <text x="46" y="36" font-size="10" font-weight="500" fill="#64748B">Azure AD SSO</text>
      <line x1="12" y1="48" x2="158" y2="48" stroke="#E2E8F0"/>
      <text x="12" y="68" class="card-detail">• SSO Corporativo</text>
      <text x="12" y="86" class="card-detail">• RBAC / SCIM</text>
      <text x="12" y="104" class="card-detail">• WIF con GCP IAM</text>
      <rect x="12" y="116" width="146" height="14" rx="3" fill="#EFF6FF"/>
      <text x="20" y="127" font-size="8.5" font-weight="600" fill="#1D4ED8">Federación de Cuentas</text>
    </g>
  </g>

  <!-- Línea de federación Entra ID con Cloud IAM -->
  <path d="M 1495 860 L 1520 860 L 1520 540 L 1490 540" fill="none" stroke="#2563EB" stroke-width="1.5" stroke-dasharray="4,4"/>
  <text x="1524" y="700" font-size="10" font-weight="600" fill="#2563EB" transform="rotate(90, 1524, 700)">SSO / Workload Identity Federation</text>

</svg>"""
    return svg

with open("Diseno/arquitectura_gcp_tobe.svg", "w", encoding="utf-8") as f:
    f.write(get_svg_content())

print("SVG generated successfully at Diseno/arquitectura_gcp_tobe.svg")

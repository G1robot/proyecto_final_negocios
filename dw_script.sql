CREATE DATABASE IF NOT EXISTS dw_contable;
USE dw_contable;

CREATE TABLE IF NOT EXISTS d_tiempo (
    id_tiempo INT PRIMARY KEY,
    fecha DATE,
    anio INT,
    mes INT,
    nombre_mes VARCHAR(20),
    trimestre INT
);

CREATE TABLE IF NOT EXISTS d_empresa (
    id_empresa INT PRIMARY KEY,
    razon_social VARCHAR(255),
    nit BIGINT,
    mes_cierre VARCHAR(50)
);

CREATE TABLE IF NOT EXISTS d_cuenta (
    id_cuenta INT PRIMARY KEY,
    codigo VARCHAR(50),
    nombre VARCHAR(255),
    tipo VARCHAR(50)
);

INSERT IGNORE INTO d_tiempo (id_tiempo, fecha, anio, mes, nombre_mes, trimestre) 
VALUES (-1, '1900-01-01', 1900, 1, 'Enero', 1);

INSERT IGNORE INTO d_empresa (id_empresa, razon_social, nit, mes_cierre) 
VALUES (-1, 'SIN EMPRESA ASIGNADA', 0, 'NA');

INSERT IGNORE INTO d_cuenta (id_cuenta, codigo, nombre, tipo) 
VALUES (-1, 'ND', 'SIN CUENTA ASIGNADA', 'NA');


CREATE TABLE IF NOT EXISTS th_ventas (
    id_venta INT PRIMARY KEY,
    id_tiempo INT,
    id_empresa INT,
    id_cuenta INT,
    total_facturado DOUBLE,
    importe_exento DOUBLE,
    importe_neto DOUBLE,
    debito_fiscal DOUBLE,
    CONSTRAINT fk_v_tiempo FOREIGN KEY (id_tiempo) REFERENCES d_tiempo(id_tiempo),
    CONSTRAINT fk_v_empresa FOREIGN KEY (id_empresa) REFERENCES d_empresa(id_empresa)
    -- Opcional: CONSTRAINT fk_v_cuenta FOREIGN KEY (id_cuenta) REFERENCES d_cuenta(id_cuenta)
);

CREATE TABLE IF NOT EXISTS th_compras (
    id_compra INT PRIMARY KEY,
    id_tiempo INT,
    id_empresa INT,
    id_cuenta INT,
    total_facturado DOUBLE,
    importe_exento DOUBLE,
    importe_neto DOUBLE,
    credito_fiscal DOUBLE,
    CONSTRAINT fk_c_tiempo FOREIGN KEY (id_tiempo) REFERENCES d_tiempo(id_tiempo),
    CONSTRAINT fk_c_empresa FOREIGN KEY (id_empresa) REFERENCES d_empresa(id_empresa)
);

CREATE TABLE IF NOT EXISTS th_nomina_pagos (
    id_pago_nomina INT PRIMARY KEY,
    id_tiempo INT,
    id_empresa INT,
    sueldo_basico DOUBLE,
    aportes_cns DOUBLE,
    aportes_afp DOUBLE,
    prevision_aguinaldo DOUBLE,
    prevision_indemnizacion DOUBLE,
    CONSTRAINT fk_n_tiempo FOREIGN KEY (id_tiempo) REFERENCES d_tiempo(id_tiempo),
    CONSTRAINT fk_n_empresa FOREIGN KEY (id_empresa) REFERENCES d_empresa(id_empresa)
);

CREATE TABLE IF NOT EXISTS th_bancarizacion (
    id_bancarizacion INT PRIMARY KEY,
    id_tiempo INT,
    id_empresa INT,
    monto_transaccion DOUBLE,
    tipo_documento_pago INT,
    CONSTRAINT fk_b_tiempo FOREIGN KEY (id_tiempo) REFERENCES d_tiempo(id_tiempo),
    CONSTRAINT fk_b_empresa FOREIGN KEY (id_empresa) REFERENCES d_empresa(id_empresa)
);

CREATE TABLE IF NOT EXISTS th_kardex_tributario (
    id_kardex INT PRIMARY KEY,
    id_tiempo INT,
    id_empresa INT,
    saldo_mes_anterior DOUBLE,
    compras_declaradas DOUBLE,
    ventas_declaradas DOUBLE,
    monto_iva DOUBLE,
    monto_it DOUBLE,
    CONSTRAINT fk_k_tiempo FOREIGN KEY (id_tiempo) REFERENCES d_tiempo(id_tiempo),
    CONSTRAINT fk_k_empresa FOREIGN KEY (id_empresa) REFERENCES d_empresa(id_empresa)
);


CREATE OR REPLACE VIEW vw_balance_comercial AS
SELECT 'INGRESO' as tipo_movimiento, t.fecha, t.anio, t.mes, t.nombre_mes, e.razon_social, 
       v.total_facturado, v.importe_exento, v.importe_neto as monto_neto, v.debito_fiscal as impuesto_iva 
FROM th_ventas v 
JOIN d_empresa e ON v.id_empresa = e.id_empresa 
JOIN d_tiempo t ON v.id_tiempo = t.id_tiempo
UNION ALL
SELECT 'EGRESO' as tipo_movimiento, t.fecha, t.anio, t.mes, t.nombre_mes, e.razon_social, 
       c.total_facturado, c.importe_exento, (c.importe_neto * -1) as monto_neto, c.credito_fiscal as impuesto_iva 
FROM th_compras c 
JOIN d_empresa e ON c.id_empresa = e.id_empresa 
JOIN d_tiempo t ON c.id_tiempo = t.id_tiempo;

CREATE OR REPLACE VIEW vw_analisis_laboral AS
SELECT t.fecha, t.anio, t.mes, t.nombre_mes, e.razon_social, n.sueldo_basico, 
       (n.aportes_cns + n.aportes_afp) as cargas_sociales, 
       (n.prevision_aguinaldo + n.prevision_indemnizacion) as previsiones, 
       (n.sueldo_basico + n.aportes_cns + n.aportes_afp + n.prevision_aguinaldo + n.prevision_indemnizacion) as costo_laboral_total 
FROM th_nomina_pagos n 
JOIN d_empresa e ON n.id_empresa = e.id_empresa 
JOIN d_tiempo t ON n.id_tiempo = t.id_tiempo;

CREATE OR REPLACE VIEW vw_kardex_tributario AS
SELECT t.fecha, t.anio, t.mes, t.nombre_mes, e.razon_social, 
       k.saldo_mes_anterior, k.compras_declaradas, k.ventas_declaradas, k.monto_iva, k.monto_it 
FROM th_kardex_tributario k 
JOIN d_empresa e ON k.id_empresa = e.id_empresa 
JOIN d_tiempo t ON k.id_tiempo = t.id_tiempo;

CREATE OR REPLACE VIEW vw_auditoria_bancarizacion AS
SELECT t.fecha, t.nombre_mes, t.anio, e.razon_social, b.monto_transaccion, b.tipo_documento_pago 
FROM th_bancarizacion b 
JOIN d_empresa e ON b.id_empresa = e.id_empresa 
JOIN d_tiempo t ON b.id_tiempo = t.id_tiempo;


ALTER TABLE th_ventas ADD CONSTRAINT fk_v_cuenta FOREIGN KEY (id_cuenta) REFERENCES d_cuenta(id_cuenta);
ALTER TABLE th_compras ADD CONSTRAINT fk_c_cuenta FOREIGN KEY (id_cuenta) REFERENCES d_cuenta(id_cuenta);
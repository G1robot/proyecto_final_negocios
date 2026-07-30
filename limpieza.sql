SET FOREIGN_KEY_CHECKS = 0;

TRUNCATE TABLE th_ventas;
TRUNCATE TABLE th_compras;
TRUNCATE TABLE th_nomina_pagos;
TRUNCATE TABLE th_bancarizacion;
TRUNCATE TABLE th_kardex_tributario;

TRUNCATE TABLE d_tiempo;
TRUNCATE TABLE d_empresa;
TRUNCATE TABLE d_cuenta;

INSERT IGNORE INTO d_tiempo (id_tiempo, fecha, anio, mes, nombre_mes, trimestre) VALUES (-1, '1900-01-01', 1900, 1, 'Enero', 1);
INSERT IGNORE INTO d_empresa (id_empresa, razon_social, nit, mes_cierre) VALUES (-1, 'SIN EMPRESA ASIGNADA', 0, 'NA');
INSERT IGNORE INTO d_cuenta (id_cuenta, codigo, nombre, tipo) VALUES (-1, 'ND', 'SIN CUENTA ASIGNADA', 'NA');

SET FOREIGN_KEY_CHECKS = 1;
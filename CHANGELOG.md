# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
## [Unreleased]

### Added

- *(trading)* Agregar modelo Contract y tipar `get_portfolio`
- *(trading)* Agregar modelo Transaction y tipar `get_statement`
- *(base-client)* Implementar keep-alive automático mediante ping periódico
- *(ws)* Implementar callbacks con timeout y máquina de estados de reconexión robusta
- *(trading)* Implementar reconexión robusta con renovación de OTP en TradingClient
- *(core)* Implementar rotación proactiva de sesiones, watchdog de latencia y protección de trades en curso
- *(trading)* Añadir método reset_demo_balance para cuentas demo

### Changed

- *(models)* Migrar clases nativas a Pydantic v2
- *(models)* Completar modelo Symbol y adoptar `model_validate` de Pydantic v2
- *(models)* Reemplazar `from_api` por `model_validate` en clase Tick
- *(models)* Completar modelo Candle y adoptar `model_validate` de Pydantic v2
- *(client)* Mejorar tipado de `list_accounts` en RestClient
- *(trading)* Tipar parámetros de `get_statement` explícitamente
- *(models)* Migrar OpenContract a Pydantic v2 con preservación de datos raw
- *(models)* Estandarizar `model_validate` y preservar payload crudo con `@model_validator`
- *(core)* Unificar arquitectura de clientes WS y mejorar robustez de la API
- *(constants)* Centralizar mapeo de REQUEST_TO_RESPONSE_TYPE para la API
- *(base-client)* Usar API pública `State.OPEN` en lugar de atributo deprecado `.closed`
- *(base-client)* Optimizar bucle de ping y ajustar intervalo a 30s
- *(logging)* Incluir nombre de clase en logs del bucle de ping para mejor trazabilidad
- *(ws)* Centralizar lógica de reconexión y asegurar concurrencia con Lock/Event
- *(api)* Exponer estabilidad de conexión mediante propiedad pública `is_connection_stable`
- *(ws)* Limpiar código redundante y centralizar lógica en ReconnectionConfig
- *(clients)* Unificar API de reconexión y delegar gestión de estado a la clase base
- *(core)* Reestructurar arquitectura de conexión, reconexión y gestión de tareas en BaseDerivWSClient
- *(core)* Estabilizar superficie de API v1, corregir bugs de OAuth/Market Data y optimizar dependencias
- *(models)* Enriquecer metadatos del esquema Pydantic v2 con descripciones explícitas de campos
- *(market_data)* [**breaking**] Remove legacy methods and bump version to 1.0.0

### Documentation

- Añade README.md para publicación; fix test watch_contract; limpia .gitignore
- *(core)* Actualizar documentación, añadir licencia MIT y corregir inconsistencias de API
- *(core)* Traducir docstrings y comentarios al inglés y estandarizar documentación de API
- *(core)* Internacionalizar documentación, añadir README bilingüe y refinar docstrings de la API pública
- *(core)* Finalizar la internacionalización (i18n) al inglés y corregir enlaces de documentación

### Fixed

- *(models)* Corregir tipo de dato de `trade_count` en Symbol
- *(client)* Manejar respuestas no-JSON en método `request` de RestClient
- *(ws)* Corregir AttributeError en resuscripción de TradingClient
- *(base-client)* Garantizar trigger de reconexión desde _ping_loop ante ConnectionClosed
- *(trading)* Añadir timeout explícito a REST y segregar niveles de log en reconexión
- *(models, trading)* Corregir tipografía en Candle, expandir tipos de transacción y corregir tipo de retorno de profit_table
- *(market_data, tests)* Corregir parámetro 'style' a 'candles' y mejorar higiene de pruebas

### Maintenance

- Add dotenv, update README and Deriv API token URLs
- *(dev)* Establecer infraestructura de pruebas con pytest y corregir propagación de configuración

### Testing

- *(coordination)* Corregir aserción para usar la propiedad pública is_connection_stable


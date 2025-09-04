// lib/services/api_service.dart - З АВТОВІДНОВЛЕННЯМ
import 'package:dio/dio.dart';
import 'package:flutter/foundation.dart';
import '../config/app_config.dart';
import '../models/energy_data.dart';

class ApiService {
  late final Dio _dio;
  String? _currentToken;
  bool _isConnected = true;
  DateTime? _lastConnectionCheck;

  // Callback для оновлення токена (буде встановлений з AuthProvider)
  Future<String?> Function()? _tokenRefreshCallback;

  static final ApiService _instance = ApiService._internal();
  factory ApiService() => _instance;

  ApiService._internal() {
    _dio = Dio(BaseOptions(
      baseUrl: AppConfig.apiUrl,
      connectTimeout: const Duration(seconds: 10),
      receiveTimeout: const Duration(seconds: 10),
      sendTimeout: const Duration(seconds: 10),
    ));

    _dio.interceptors.add(LogInterceptor(
      requestBody: false,
      responseBody: false,
      error: true,
      requestHeader: false,
      responseHeader: false,
      logPrint: (obj) {
        if (kDebugMode) {
          debugPrint('API: $obj');
        }
      },
    ));

    // Автоматично додаємо токен до заголовків + обробка помилок
    _dio.interceptors.add(InterceptorsWrapper(
      onRequest: (options, handler) {
        if (_currentToken != null) {
          options.headers['Authorization'] = 'Bearer $_currentToken';
          debugPrint('API: Using token for ${options.path}');
        } else {
          debugPrint('API: ⚠️ No token available for ${options.path}');
        }
        handler.next(options);
      },
      onResponse: (response, handler) {
        // API працює - позначаємо як підключений
        _isConnected = true;
        _lastConnectionCheck = DateTime.now();
        handler.next(response);
      },
      onError: (error, handler) async {
        debugPrint(
            'API: ❌ Error ${error.response?.statusCode} for ${error.requestOptions.path}');

        if (error.response?.statusCode == 401) {
          debugPrint('API: 🔑 Token expired - attempting refresh...');

          // Спробуємо оновити токен
          if (_tokenRefreshCallback != null) {
            try {
              final newToken = await _tokenRefreshCallback!();
              if (newToken != null && newToken != _currentToken) {
                _currentToken = newToken;
                debugPrint('API: ✅ Token refreshed, retrying request...');

                // Повторюємо запит з новим токеном
                final options = error.requestOptions;
                options.headers['Authorization'] = 'Bearer $newToken';

                try {
                  final response = await _dio.fetch(options);
                  handler.resolve(response);
                  return;
                } catch (retryError) {
                  debugPrint('API: ❌ Retry failed: $retryError');
                }
              }
            } catch (refreshError) {
              debugPrint('API: ❌ Token refresh failed: $refreshError');
            }
          }
        }

        // Перевіряємо стан підключення при помилках мережі
        if (error.type == DioExceptionType.connectionError ||
            error.type == DioExceptionType.connectionTimeout ||
            error.type == DioExceptionType.receiveTimeout ||
            error.type == DioExceptionType.sendTimeout) {
          _isConnected = false;
          debugPrint('API: 🔴 Connection issues detected');
        }

        handler.next(error);
      },
    ));
  }

  // Встановити токен
  void setToken(String? token) {
    _currentToken = token;
    debugPrint('API: 🔑 Token ${token != null ? "set" : "cleared"}');
  }

  // Встановити callback для оновлення токена
  void setTokenRefreshCallback(Future<String?> Function() callback) {
    _tokenRefreshCallback = callback;
    debugPrint('API: 🔄 Token refresh callback set');
  }

  // Отримати поточний токен
  String? get currentToken => _currentToken;

  // Статус підключення
  bool get isConnected => _isConnected;

  // Перевірка підключення з автоматичним відновленням
  Future<bool> checkConnection() async {
    // Якщо недавно перевіряли і все було ОК - не перевіряємо знову
    if (_isConnected &&
        _lastConnectionCheck != null &&
        DateTime.now().difference(_lastConnectionCheck!).inSeconds < 30) {
      return true;
    }

    try {
      debugPrint('API: 🔍 Checking connection...');

      final response = await _dio.get(
        '/health',
        options: Options(
          receiveTimeout: const Duration(seconds: 5),
          sendTimeout: const Duration(seconds: 5),
        ),
      );

      final isOk = response.statusCode == 200;
      _isConnected = isOk;
      _lastConnectionCheck = DateTime.now();

      debugPrint('API: ${isOk ? "✅" : "❌"} Connection check result: $isOk');
      return isOk;
    } catch (e) {
      _isConnected = false;
      debugPrint('API: ❌ Connection check failed: $e');
      return false;
    }
  }

  // Безпечний виклик API з автоматичною перевіркою
  Future<T?> _safeApiCall<T>(Future<T> Function() apiCall,
      [String? operation]) async {
    try {
      // Якщо токена немає для захищених операцій
      if (_currentToken == null && operation != 'health') {
        debugPrint('API: ⚠️ No token for operation: $operation');
        return null;
      }

      return await apiCall();
    } on DioException catch (e) {
      if (e.response?.statusCode == 401) {
        debugPrint('API: 🔑 Auth error for $operation - token may be expired');
      } else if (e.type == DioExceptionType.connectionError) {
        debugPrint('API: 🔴 Connection error for $operation');
        _isConnected = false;
      } else {
        debugPrint('API: ❌ Error for $operation: ${e.message}');
      }
      return null;
    } catch (e) {
      debugPrint('API: ❌ Unexpected error for $operation: $e');
      return null;
    }
  }

  // Test login
  Future<Map<String, dynamic>> testLogin() async {
    try {
      final response = await _dio.post('/auth/test', data: {
        'email': 'test@solar.com',
      });
      return response.data;
    } on DioException catch (e) {
      throw _handleError(e);
    }
  }

  Future<Map<String, dynamic>> authenticateWithGoogle(String idToken) async {
    try {
      final response = await _dio.post('/auth/google', data: {
        'credential': idToken,
      });
      return response.data;
    } on DioException catch (e) {
      throw _handleError(e);
    }
  }

  Future<Map<String, dynamic>?> getCurrentUser([String? token]) async {
    return await _safeApiCall(() async {
      final options = token != null
          ? Options(headers: {'Authorization': 'Bearer $token'})
          : null;

      final response = await _dio.get('/auth/me', options: options);
      return response.data;
    }, 'getCurrentUser');
  }

  // Devices
  Future<List<dynamic>> getDevices([String? token]) async {
    final result = await _safeApiCall(() async {
      final options = token != null
          ? Options(headers: {'Authorization': 'Bearer $token'})
          : null;

      final response = await _dio.get('/devices', options: options);
      return response.data;
    }, 'getDevices');

    return result ?? [];
  }

  Future<Map<String, dynamic>?> addDevice(
    String? token,
    String deviceId,
    String confirmationCode,
    String? name,
  ) async {
    return await _safeApiCall(() async {
      final options = token != null
          ? Options(headers: {'Authorization': 'Bearer $token'})
          : null;

      final response = await _dio.post(
        '/devices',
        data: {
          'deviceId': deviceId,
          'confirmationCode': confirmationCode,
          'name': name,
        },
        options: options,
      );
      return response.data;
    }, 'addDevice');
  }

  Future<bool> deleteDevice(String? token, String deviceId) async {
    final result = await _safeApiCall(() async {
      final options = token != null
          ? Options(headers: {'Authorization': 'Bearer $token'})
          : null;

      await _dio.delete('/devices/$deviceId', options: options);
      return true;
    }, 'deleteDevice');

    return result ?? false;
  }

  Future<bool> controlDevice(
    String? token,
    String deviceId,
    String command,
    bool state,
  ) async {
    final result = await _safeApiCall(() async {
      final options = token != null
          ? Options(headers: {'Authorization': 'Bearer $token'})
          : null;

      await _dio.post(
        '/devices/$deviceId/control',
        data: {
          'command': command,
          'state': state,
        },
        options: options,
      );
      return true;
    }, 'controlDevice');

    return result ?? false;
  }

  Future<bool> shareDevice(String? token, String deviceId, String email) async {
    final result = await _safeApiCall(() async {
      final options = token != null
          ? Options(headers: {'Authorization': 'Bearer $token'})
          : null;

      await _dio.post(
        '/devices/$deviceId/share',
        data: {'email': email},
        options: options,
      );
      return true;
    }, 'shareDevice');

    return result ?? false;
  }

  // ============ ЕНЕРГЕТИЧНІ ДАНІ ============

  // Отримання енергетичних даних з retry логікою
  Future<List<EnergyData>> getEnergyData(
    String? token,
    String deviceId, {
    String period = '24h',
    int limit = 1000,
  }) async {
    final result = await _safeApiCall(() async {
      debugPrint('API: 📊 Getting energy data for $deviceId, period: $period');

      final response = await _dio.get(
        '/devices/$deviceId/energy',
        queryParameters: {
          'period': period,
          'limit': limit.toString(),
        },
      );

      final data = response.data['data'] as List;
      final energyDataList =
          data.map((json) => EnergyData.fromJson(json)).toList();

      debugPrint(
          'API: ✅ Retrieved ${energyDataList.length} energy data points');
      return energyDataList;
    }, 'getEnergyData');

    return result ?? [];
  }

  // Додавання енергетичних даних з retry
  Future<bool> addEnergyData(
    String? token,
    String deviceId,
    EnergyData energyData,
  ) async {
    final result = await _safeApiCall(() async {
      await _dio.post(
        '/devices/$deviceId/energy',
        data: {
          'powerKw': energyData.powerKw,
          'energyKwh': energyData.energyKwh,
          'timestamp': energyData.timestamp.toIso8601String(),
        },
        options: Options(
          sendTimeout: const Duration(seconds: 5),
        ),
      );
      return true;
    }, 'addEnergyData');

    return result ?? false;
  }

  // Очищення енергетичних даних
  Future<bool> clearEnergyData(String? token, String deviceId) async {
    final result = await _safeApiCall(() async {
      final response = await _dio.delete('/devices/$deviceId/energy');
      debugPrint(
          'API: 🗑️ Energy data cleared - ${response.data['deletedCount']} records');
      return true;
    }, 'clearEnergyData');

    return result ?? false;
  }

  // Статистика енергетичних даних
  Future<Map<String, dynamic>?> getEnergyStats(
    String? token,
    String deviceId, {
    String period = '24h',
  }) async {
    return await _safeApiCall(() async {
      final response = await _dio.get(
        '/devices/$deviceId/energy/stats',
        queryParameters: {'period': period},
      );

      return response.data['stats'] as Map<String, dynamic>;
    }, 'getEnergyStats');
  }

  // Debug інформація
  Future<Map<String, dynamic>?> getDebugInfo([String? token]) async {
    return await _safeApiCall(() async {
      final response = await _dio.get('/debug/codes');
      return response.data;
    }, 'getDebugInfo');
  }

  String _handleError(DioException error) {
    if (error.response != null) {
      final data = error.response!.data;
      if (data is Map && data.containsKey('error')) {
        return data['error'];
      }
    }

    switch (error.type) {
      case DioExceptionType.connectionTimeout:
      case DioExceptionType.sendTimeout:
      case DioExceptionType.receiveTimeout:
        _isConnected = false;
        return 'Timeout - перевірте підключення';
      case DioExceptionType.connectionError:
        _isConnected = false;
        return 'Помилка підключення до сервера';
      case DioExceptionType.badResponse:
        if (error.response?.statusCode == 401) {
          return 'Помилка авторизації - увійдіть знову';
        }
        return 'Помилка сервера: ${error.response?.statusCode}';
      default:
        return 'Невідома помилка: ${error.message}';
    }
  }
}

# Task 06：实现用户认证服务（gateway-auth）

## 元信息

| 字段 | 值 |
|---|---|
| ID | 06 |
| 阶段 | 核心后端（第 1 层） |
| 依赖 | Task 01（后端工程结构） |
| 对应设计章节 | 第 14.1 节（认证 API）、第 6.4 节（Gateway 后端职责 1-2） |
| 预估耗时 | 4-6 小时 |

## 目标

实现完整的用户认证链路：JWT Token 签发/校验 → Spring Security Filter → 用户上下文传递 → 3 个认证 API。

## 执行步骤

### 1. 创建 JWT Token 工具类

`gateway-auth/src/main/java/.../auth/JwtTokenProvider.java`

```java
@Component
public class JwtTokenProvider {
    @Value("${jwt.secret}")
    private String secret;
    @Value("${jwt.expiration}")
    private long expiration;  // 毫秒

    private SecretKey key;

    @PostConstruct
    public void init() {
        key = Keys.hmacShaKeyFor(Decoders.BASE64.decode(secret));
    }

    public String generateToken(String userId, String username, String tenantId) {
        return Jwts.builder()
            .subject(userId)
            .claim("username", username)
            .claim("tenantId", tenantId)
            .issuedAt(new Date())
            .expiration(new Date(System.currentTimeMillis() + expiration))
            .signWith(key)
            .compact();
    }

    public Claims parseToken(String token) {
        return Jwts.parser()
            .verifyWith(key)
            .build()
            .parseSignedClaims(token)
            .getPayload();
    }

    public boolean validateToken(String token) {
        try {
            parseToken(token);
            return true;
        } catch (JwtException | IllegalArgumentException e) {
            return false;
        }
    }
}
```

### 2. 创建用户上下文（ThreadLocal）

`gateway-auth/src/main/java/.../auth/UserContext.java`

```java
public class UserContext {
    private static final ThreadLocal<String> USER_ID = new ThreadLocal<>();
    private static final ThreadLocal<String> USERNAME = new ThreadLocal<>();
    private static final ThreadLocal<String> TENANT_ID = new ThreadLocal<>();

    public static void set(String userId, String username, String tenantId) {
        USER_ID.set(userId);
        USERNAME.set(username);
        TENANT_ID.set(tenantId);
    }

    public static String getUserId() { return USER_ID.get(); }
    public static String getUsername() { return USERNAME.get(); }
    public static String getTenantId() { return TENANT_ID.get(); }

    public static void clear() {
        USER_ID.remove();
        USERNAME.remove();
        TENANT_ID.remove();
    }
}
```

### 3. 创建认证过滤器

`gateway-auth/src/main/java/.../auth/AuthFilter.java`

```java
@Component
@Order(1)
public class AuthFilter extends OncePerRequestFilter {
    private final JwtTokenProvider jwtTokenProvider;

    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain chain) throws ServletException, IOException {
        String header = request.getHeader("Authorization");
        if (header != null && header.startsWith("Bearer ")) {
            String token = header.substring(7);
            if (jwtTokenProvider.validateToken(token)) {
                Claims claims = jwtTokenProvider.parseToken(token);
                UserContext.set(
                    claims.getSubject(),
                    claims.get("username", String.class),
                    claims.get("tenantId", String.class)
                );
            }
        }
        try {
            chain.doFilter(request, response);
        } finally {
            UserContext.clear();
        }
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String path = request.getRequestURI();
        return path.startsWith("/api/auth/login")
            || path.startsWith("/internal/")
            || path.startsWith("/actuator/")
            || path.startsWith("/swagger")
            || path.startsWith("/v3/api-docs");
    }
}
```

### 4. 创建 Spring Security 配置

`gateway-auth/src/main/java/.../auth/config/SecurityConfig.java`

```java
@Configuration
@EnableWebSecurity
public class SecurityConfig {
    @Bean
    public SecurityFilterChain filterChain(HttpSecurity http) throws Exception {
        http
            .csrf(AbstractHttpConfigurer::disable)
            .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
            .authorizeHttpRequests(auth -> auth
                .requestMatchers("/api/auth/login").permitAll()
                .requestMatchers("/internal/**").permitAll()
                .requestMatchers("/actuator/**").permitAll()
                .requestMatchers("/swagger-ui/**", "/v3/api-docs/**").permitAll()
                .anyRequest().authenticated()
            )
            .addFilterBefore(authFilter, UsernamePasswordAuthenticationFilter.class);
        return http.build();
    }
}
```

### 5. 创建认证 Controller

`gateway-auth/src/main/java/.../auth/controller/AuthController.java`

三个 API：

#### POST /api/auth/login

```java
@PostMapping("/login")
public ApiResponse<LoginVO> login(@RequestBody LoginRequest request) {
    // 1. 校验用户名密码（MVP 可硬编码或查数据库）
    // 2. 生成 JWT Token
    // 3. 返回 token + 用户信息
}
```

请求体：
```json
{
  "username": "admin",
  "password": "admin123"
}
```

响应体：
```json
{
  "code": 200,
  "message": "success",
  "data": {
    "token": "eyJhbGciOiJIUzI1NiJ9...",
    "user": {
      "userId": "1",
      "username": "admin",
      "tenantId": "default"
    }
  }
}
```

#### GET /api/auth/me

```java
@GetMapping("/me")
public ApiResponse<UserVO> me() {
    // 从 UserContext 获取当前用户信息
    String userId = UserContext.getUserId();
    // 查询用户详情并返回
}
```

#### POST /api/auth/logout

```java
@PostMapping("/logout")
public ApiResponse<Void> logout() {
    // MVP 阶段只清除服务端上下文，Token 过期靠 TTL
    // 后续可加 Token 黑名单（Redis）
    return ApiResponse.success();
}
```

### 6. 创建 DTO / VO 类

```
gateway-auth/src/main/java/.../auth/dto/
├── LoginRequest.java       // { username, password }
└── LoginVO.java            // { token, user: { userId, username, tenantId } }
```

### 7. 创建权限校验服务（预留）

`PermissionService.java` — MVP 阶段实现简单逻辑：

```java
@Service
public class PermissionService {
    public boolean canAccessCatalog(String userId, String catalog) {
        // MVP: 所有用户可访问所有 Catalog
        return true;
    }
    public boolean canSubmitQuery(String userId) {
        // MVP: 检查用户是否在黑名单
        return true;
    }
}
```

### 8. MVP 用户数据方案

MVP 阶段不建用户表，使用内存用户：

```java
// application-dev.yml
paimon:
  users:
    - userId: "1"
      username: "admin"
      password: "admin123"
      tenantId: "default"
    - userId: "2"
      username: "viewer"
      password: "viewer123"
      tenantId: "default"
```

通过 `@ConfigurationProperties` 读取。

## 验收标准

1. ✅ `POST /api/auth/login` 用户名密码正确返回 JWT Token
2. ✅ 错误密码返回 401
3. ✅ `GET /api/auth/me` 带 Token 返回用户信息
4. ✅ 不带 Token 访问 `/api/auth/me` 返回 401
5. ✅ `POST /api/auth/logout` 正常返回
6. ✅ `/internal/query/callback` 不需要认证可访问
7. ✅ UserContext 在请求生命周期内正确设置和清除
8. ✅ Token 过期后访问返回 401

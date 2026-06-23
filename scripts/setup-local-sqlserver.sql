-- =============================================================================
-- CHẠY BẰNG TÀI KHOẢN SA / ADMIN trên SSMS (kết nối Server=10.0.0.4)
-- User 'dev' KHÔNG có quyền CREATE DATABASE — bước này bắt buộc trước dotnet ef
-- =============================================================================

USE master;
GO

-- 1) Tạo database (bỏ qua nếu đã có)
IF NOT EXISTS (SELECT 1 FROM sys.databases WHERE name = N'KafkaPoc')
BEGIN
    CREATE DATABASE KafkaPoc;
    PRINT 'Database KafkaPoc created.';
END
ELSE
BEGIN
    PRINT 'Database KafkaPoc already exists.';
END
GO

-- 2) Tạo login 'dev' ở server level (bỏ qua nếu login đã tồn tại)
IF NOT EXISTS (SELECT 1 FROM sys.server_principals WHERE name = N'dev')
BEGIN
    CREATE LOGIN dev WITH PASSWORD = 'dev@123', CHECK_POLICY = OFF;
    PRINT 'Login dev created.';
END
GO

-- 3) Map user trong database và cấp quyền
USE KafkaPoc;
GO

IF NOT EXISTS (SELECT 1 FROM sys.database_principals WHERE name = N'dev')
BEGIN
    CREATE USER dev FOR LOGIN dev;
END
GO

ALTER ROLE db_owner ADD MEMBER dev;
GO

PRINT 'Done. Now run dotnet ef database update from project folder.';
GO

-- 4) Kiểm tra (sau khi chạy dotnet ef sẽ thấy thêm bảng)
-- SELECT name FROM sys.tables ORDER BY name;

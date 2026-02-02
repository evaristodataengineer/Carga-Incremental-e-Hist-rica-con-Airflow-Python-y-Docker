-- ============================================
-- Script de Inicialización de PostgreSQL
-- Crea esquema y datos de ejemplo para el proyecto
-- ============================================

-- Crear esquema para datos de negocio
CREATE SCHEMA IF NOT EXISTS sales;

-- ============================================
-- TABLA: Customers (para SCD Type 2)
-- ============================================
CREATE TABLE IF NOT EXISTS sales.customers (
    customer_id SERIAL PRIMARY KEY,
    customer_name VARCHAR(100) NOT NULL,
    email VARCHAR(100) UNIQUE NOT NULL,
    phone VARCHAR(20),
    address VARCHAR(255),
    city VARCHAR(50),
    country VARCHAR(50) DEFAULT 'Peru',
    customer_segment VARCHAR(50) DEFAULT 'Regular',
    credit_limit DECIMAL(12,2) DEFAULT 1000.00,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ============================================
-- TABLA: Products (para carga incremental)
-- ============================================
CREATE TABLE IF NOT EXISTS sales.products (
    product_id SERIAL PRIMARY KEY,
    product_name VARCHAR(100) NOT NULL,
    category VARCHAR(50),
    subcategory VARCHAR(50),
    brand VARCHAR(50),
    unit_price DECIMAL(10,2) NOT NULL,
    cost_price DECIMAL(10,2),
    stock_quantity INTEGER DEFAULT 0,
    is_active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ============================================
-- TABLA: Orders (para carga incremental por timestamp)
-- ============================================
CREATE TABLE IF NOT EXISTS sales.orders (
    order_id SERIAL PRIMARY KEY,
    customer_id INTEGER REFERENCES sales.customers(customer_id),
    order_date DATE NOT NULL,
    order_status VARCHAR(20) DEFAULT 'pending',
    payment_method VARCHAR(30),
    shipping_address VARCHAR(255),
    subtotal DECIMAL(12,2),
    tax_amount DECIMAL(12,2),
    shipping_cost DECIMAL(10,2) DEFAULT 0,
    total_amount DECIMAL(12,2),
    notes TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ============================================
-- TABLA: Order Items (para carga incremental por ID)
-- ============================================
CREATE TABLE IF NOT EXISTS sales.order_items (
    item_id SERIAL PRIMARY KEY,
    order_id INTEGER REFERENCES sales.orders(order_id),
    product_id INTEGER REFERENCES sales.products(product_id),
    quantity INTEGER NOT NULL,
    unit_price DECIMAL(10,2) NOT NULL,
    discount_percent DECIMAL(5,2) DEFAULT 0,
    line_total DECIMAL(12,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ============================================
-- TABLA: Watermarks (para control de carga incremental)
-- ============================================
CREATE TABLE IF NOT EXISTS sales.watermarks (
    table_name VARCHAR(100) PRIMARY KEY,
    last_value VARCHAR(100),
    last_run_at TIMESTAMP,
    rows_processed INTEGER DEFAULT 0,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ============================================
-- INSERTAR DATOS DE EJEMPLO: Customers
-- ============================================
INSERT INTO sales.customers (customer_name, email, phone, address, city, country, customer_segment, credit_limit) VALUES
('María García López', 'maria.garcia@email.com', '+51 999 111 222', 'Av. Arequipa 1234', 'Lima', 'Peru', 'Premium', 5000.00),
('Juan Carlos Rodríguez', 'jc.rodriguez@email.com', '+51 999 333 444', 'Jr. de la Unión 567', 'Lima', 'Peru', 'Regular', 2000.00),
('Ana Sofía Martínez', 'ana.martinez@email.com', '+51 999 555 666', 'Calle Las Flores 890', 'Arequipa', 'Peru', 'Premium', 7500.00),
('Carlos Alberto Sánchez', 'carlos.sanchez@email.com', '+51 999 777 888', 'Av. Pardo 123', 'Miraflores', 'Peru', 'VIP', 15000.00),
('Lucía Fernández Torres', 'lucia.fernandez@email.com', '+51 999 999 000', 'Jr. Cusco 456', 'Cusco', 'Peru', 'Regular', 1500.00),
('Roberto Díaz Morales', 'roberto.diaz@email.com', '+51 988 111 222', 'Av. Brasil 789', 'Lima', 'Peru', 'Regular', 2500.00),
('Patricia Ruiz Vargas', 'patricia.ruiz@email.com', '+51 988 333 444', 'Calle Sol 321', 'Trujillo', 'Peru', 'Premium', 6000.00),
('Diego Mendoza Cruz', 'diego.mendoza@email.com', '+51 988 555 666', 'Av. Larco 654', 'Miraflores', 'Peru', 'VIP', 20000.00),
('Valentina López Quispe', 'valentina.lopez@email.com', '+51 988 777 888', 'Jr. Puno 987', 'Puno', 'Peru', 'Regular', 1000.00),
('Fernando Castro Silva', 'fernando.castro@email.com', '+51 988 999 000', 'Av. Javier Prado 147', 'San Isidro', 'Peru', 'Premium', 8000.00);

-- ============================================
-- INSERTAR DATOS DE EJEMPLO: Products
-- ============================================
INSERT INTO sales.products (product_name, category, subcategory, brand, unit_price, cost_price, stock_quantity) VALUES
('Laptop HP Pavilion 15', 'Electronics', 'Computers', 'HP', 2499.99, 1899.00, 50),
('iPhone 15 Pro 256GB', 'Electronics', 'Smartphones', 'Apple', 4999.99, 4200.00, 100),
('Samsung Galaxy S24', 'Electronics', 'Smartphones', 'Samsung', 3599.99, 2800.00, 75),
('Monitor Dell 27" 4K', 'Electronics', 'Monitors', 'Dell', 1299.99, 950.00, 30),
('Teclado Logitech MX Keys', 'Accessories', 'Keyboards', 'Logitech', 449.99, 320.00, 200),
('Mouse Logitech MX Master 3', 'Accessories', 'Mice', 'Logitech', 399.99, 280.00, 150),
('Audífonos Sony WH-1000XM5', 'Electronics', 'Audio', 'Sony', 1499.99, 1100.00, 80),
('Tablet iPad Air 256GB', 'Electronics', 'Tablets', 'Apple', 2799.99, 2300.00, 60),
('Webcam Logitech C920', 'Accessories', 'Cameras', 'Logitech', 299.99, 180.00, 120),
('SSD Samsung 1TB', 'Components', 'Storage', 'Samsung', 449.99, 320.00, 200),
('RAM Corsair 32GB DDR5', 'Components', 'Memory', 'Corsair', 599.99, 450.00, 100),
('Fuente Corsair 750W', 'Components', 'Power', 'Corsair', 399.99, 280.00, 80),
('Case NZXT H510', 'Components', 'Cases', 'NZXT', 349.99, 240.00, 40),
('Cooler Noctua NH-D15', 'Components', 'Cooling', 'Noctua', 449.99, 320.00, 50),
('GPU RTX 4070', 'Components', 'Graphics', 'NVIDIA', 2499.99, 2100.00, 25);

-- ============================================
-- INSERTAR DATOS DE EJEMPLO: Orders
-- ============================================
INSERT INTO sales.orders (customer_id, order_date, order_status, payment_method, shipping_address, subtotal, tax_amount, shipping_cost, total_amount) VALUES
(1, '2024-01-15', 'completed', 'credit_card', 'Av. Arequipa 1234, Lima', 2499.99, 449.99, 50.00, 2999.98),
(2, '2024-01-16', 'completed', 'debit_card', 'Jr. de la Unión 567, Lima', 4999.99, 899.99, 0.00, 5899.98),
(3, '2024-01-17', 'shipped', 'credit_card', 'Calle Las Flores 890, Arequipa', 1749.98, 314.99, 80.00, 2144.97),
(4, '2024-01-18', 'completed', 'paypal', 'Av. Pardo 123, Miraflores', 7599.97, 1367.99, 0.00, 8967.96),
(5, '2024-01-19', 'processing', 'credit_card', 'Jr. Cusco 456, Cusco', 449.99, 80.99, 100.00, 630.98),
(1, '2024-01-20', 'completed', 'credit_card', 'Av. Arequipa 1234, Lima', 3599.99, 647.99, 50.00, 4297.98),
(6, '2024-01-21', 'completed', 'debit_card', 'Av. Brasil 789, Lima', 1299.99, 233.99, 0.00, 1533.98),
(7, '2024-01-22', 'shipped', 'credit_card', 'Calle Sol 321, Trujillo', 2799.99, 503.99, 120.00, 3423.98),
(8, '2024-01-23', 'completed', 'paypal', 'Av. Larco 654, Miraflores', 5499.98, 989.99, 0.00, 6489.97),
(9, '2024-01-24', 'pending', 'credit_card', 'Jr. Puno 987, Puno', 449.99, 80.99, 150.00, 680.98),
(10, '2024-01-25', 'completed', 'credit_card', 'Av. Javier Prado 147, San Isidro', 2499.99, 449.99, 0.00, 2949.98),
(2, '2024-01-26', 'completed', 'debit_card', 'Jr. de la Unión 567, Lima', 899.98, 161.99, 30.00, 1091.97),
(3, '2024-01-27', 'processing', 'credit_card', 'Calle Las Flores 890, Arequipa', 1499.99, 269.99, 80.00, 1849.98),
(4, '2024-01-28', 'completed', 'paypal', 'Av. Pardo 123, Miraflores', 4999.99, 899.99, 0.00, 5899.98),
(5, '2024-01-29', 'shipped', 'credit_card', 'Jr. Cusco 456, Cusco', 599.99, 107.99, 100.00, 807.98);

-- ============================================
-- INSERTAR DATOS DE EJEMPLO: Order Items
-- ============================================
INSERT INTO sales.order_items (order_id, product_id, quantity, unit_price, discount_percent, line_total) VALUES
(1, 1, 1, 2499.99, 0, 2499.99),
(2, 2, 1, 4999.99, 0, 4999.99),
(3, 5, 1, 449.99, 0, 449.99),
(3, 6, 1, 399.99, 0, 399.99),
(3, 9, 3, 299.99, 0, 899.97),
(4, 7, 2, 1499.99, 0, 2999.98),
(4, 3, 1, 3599.99, 0, 3599.99),
(4, 10, 2, 449.99, 10, 809.98),
(5, 5, 1, 449.99, 0, 449.99),
(6, 3, 1, 3599.99, 0, 3599.99),
(7, 4, 1, 1299.99, 0, 1299.99),
(8, 8, 1, 2799.99, 0, 2799.99),
(9, 2, 1, 4999.99, 10, 4499.99),
(9, 6, 1, 399.99, 0, 399.99),
(9, 9, 2, 299.99, 0, 599.98),
(10, 5, 1, 449.99, 0, 449.99),
(11, 1, 1, 2499.99, 0, 2499.99),
(12, 5, 2, 449.99, 0, 899.98),
(13, 7, 1, 1499.99, 0, 1499.99),
(14, 2, 1, 4999.99, 0, 4999.99),
(15, 11, 1, 599.99, 0, 599.99);

-- ============================================
-- FUNCIÓN: Trigger para actualizar updated_at
-- ============================================
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ language 'plpgsql';

-- Aplicar trigger a todas las tablas
CREATE TRIGGER update_customers_updated_at
    BEFORE UPDATE ON sales.customers
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_products_updated_at
    BEFORE UPDATE ON sales.products
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_orders_updated_at
    BEFORE UPDATE ON sales.orders
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- ============================================
-- FUNCIÓN: Simular nuevos datos (para demos)
-- ============================================
CREATE OR REPLACE FUNCTION sales.simulate_new_order()
RETURNS INTEGER AS $$
DECLARE
    v_customer_id INTEGER;
    v_order_id INTEGER;
    v_product_id INTEGER;
    v_quantity INTEGER;
    v_unit_price DECIMAL(10,2);
    v_subtotal DECIMAL(12,2);
BEGIN
    -- Seleccionar cliente aleatorio
    SELECT customer_id INTO v_customer_id 
    FROM sales.customers 
    ORDER BY RANDOM() 
    LIMIT 1;
    
    -- Crear orden
    INSERT INTO sales.orders (
        customer_id, 
        order_date, 
        order_status, 
        payment_method,
        subtotal,
        tax_amount,
        total_amount
    ) VALUES (
        v_customer_id,
        CURRENT_DATE,
        'pending',
        (ARRAY['credit_card', 'debit_card', 'paypal'])[floor(random() * 3 + 1)],
        0, 0, 0
    ) RETURNING order_id INTO v_order_id;
    
    -- Agregar 1-3 productos aleatorios
    FOR i IN 1..floor(random() * 3 + 1)::integer LOOP
        SELECT product_id, unit_price INTO v_product_id, v_unit_price
        FROM sales.products 
        WHERE is_active = TRUE
        ORDER BY RANDOM() 
        LIMIT 1;
        
        v_quantity := floor(random() * 3 + 1)::integer;
        
        INSERT INTO sales.order_items (
            order_id, 
            product_id, 
            quantity, 
            unit_price, 
            line_total
        ) VALUES (
            v_order_id,
            v_product_id,
            v_quantity,
            v_unit_price,
            v_quantity * v_unit_price
        );
    END LOOP;
    
    -- Actualizar totales de la orden
    SELECT SUM(line_total) INTO v_subtotal
    FROM sales.order_items
    WHERE order_id = v_order_id;
    
    UPDATE sales.orders SET
        subtotal = v_subtotal,
        tax_amount = v_subtotal * 0.18,
        total_amount = v_subtotal * 1.18
    WHERE order_id = v_order_id;
    
    RETURN v_order_id;
END;
$$ LANGUAGE plpgsql;

-- ============================================
-- FUNCIÓN: Simular cambio de cliente (para SCD)
-- ============================================
CREATE OR REPLACE FUNCTION sales.simulate_customer_change()
RETURNS INTEGER AS $$
DECLARE
    v_customer_id INTEGER;
    v_segments TEXT[] := ARRAY['Regular', 'Premium', 'VIP'];
    v_cities TEXT[] := ARRAY['Lima', 'Arequipa', 'Cusco', 'Trujillo', 'Piura'];
BEGIN
    -- Seleccionar cliente aleatorio
    SELECT customer_id INTO v_customer_id 
    FROM sales.customers 
    ORDER BY RANDOM() 
    LIMIT 1;
    
    -- Actualizar con cambios aleatorios
    UPDATE sales.customers SET
        customer_segment = v_segments[floor(random() * 3 + 1)],
        city = v_cities[floor(random() * 5 + 1)],
        credit_limit = credit_limit * (0.8 + random() * 0.4),
        address = 'Nueva Dirección ' || floor(random() * 1000)::text
    WHERE customer_id = v_customer_id;
    
    RETURN v_customer_id;
END;
$$ LANGUAGE plpgsql;

-- ============================================
-- MENSAJE DE CONFIRMACIÓN
-- ============================================
DO $$
BEGIN
    RAISE NOTICE '✅ Base de datos inicializada correctamente';
    RAISE NOTICE '📊 Tablas creadas: customers, products, orders, order_items, watermarks';
    RAISE NOTICE '📝 Datos de ejemplo insertados';
    RAISE NOTICE '⚡ Funciones de simulación disponibles:';
    RAISE NOTICE '   - sales.simulate_new_order()';
    RAISE NOTICE '   - sales.simulate_customer_change()';
END $$;

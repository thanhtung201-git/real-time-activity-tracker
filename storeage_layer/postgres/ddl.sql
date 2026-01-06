CREATE SCHEMA IF NOT EXISTS realtime ;

-- tạo bảng agg_activity_by_hour
CREATE TABLE IF NOT EXISTS realtime.agg_activity_by_hour(
	event_hour INT NOT NULL ,
	event_date DATE NOT NULL ,
	total_events BIGINT NOT NULL ,
	PRIMARY KEY(event_date,event_hour)
	
);

-- tạo bảng agg_hot_repo
CREATE TABLE IF NOT EXISTS realtime.agg_hot_repo(
	window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    repo_name TEXT NOT NULL,
    repo_event_count BIGINT NOT NULL,
    PRIMARY KEY (window_start, window_end, repo_name)
);

-- tạo bảng agg_active_developer
CREATE TABLE IF NOT EXISTS realtime.agg_active_developers (
    event_hour INT NOT NULL,
    actor_login TEXT NOT NULL,
    activity_count BIGINT NOT NULL,
    PRIMARY KEY (event_hour, actor_login)
);

--tạo bảng agg_event_type_distribution 
CREATE TABLE IF NOT EXISTS realtime.agg_event_type_distribution (
    event_type TEXT PRIMARY KEY,
    event_count BIGINT NOT NULL
);

COMMENT ON TABLE realtime.agg_activity_by_hour IS
'Số lượng sự kiện GitHub được tổng hợp theo giờ';

COMMENT ON TABLE realtime.agg_hot_repo IS
'Các kho lưu trữ hoạt động hàng đầu dựa trên số lượng sự kiện.';

COMMENT ON TABLE realtime.agg_active_developers IS
'Các nhà phát triển GitHub tích cực nhất';

COMMENT ON TABLE realtime.agg_event_type_distribution IS
'Phân bố các loại sự kiện GitHub';

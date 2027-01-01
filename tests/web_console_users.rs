//! Multi-tab browser steps for managing cluster accounts from the web console Users panel.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Independent browser tabs for two or more concurrent operators, execution-reference
//!   capture, secret-privacy checks across URL and storage, and horizontal-overflow checks on
//!   narrow viewports.
//! - **Depends on.** The Playwright browser context held by `ScenarioWorld` and the public console
//!   URLs served by the scenario cluster.
//! - **Must not know.** Console Leptos signals, server session internals, or consensus state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "drives independent Playwright tabs for cluster user management scenarios"
    )
)]

use base64::Engine as _;
use cucumber::{then, when};
use meticulous::OptionExt as _;
use playwright_rs::Playwright;

use super::{
    ScenarioWorld, WEB_CONSOLE_ASSERTION_TIMEOUT, chromium_launch_options, current_leader_node,
    expand_placeholders, web_console_connections, web_console_page,
};

async fn ensure_browser_context(
    world: &mut ScenarioWorld,
) -> Result<playwright_rs::BrowserContext, String> {
    if let Some(context) = world.browser_context.clone() {
        return Ok(context);
    }
    let playwright = Playwright::launch()
        .await
        .map_err(|error| error.to_string())?;
    let browser = playwright
        .chromium()
        .launch_with_options(chromium_launch_options())
        .await
        .map_err(|error| error.to_string())?;
    let context = browser
        .new_context()
        .await
        .map_err(|error| error.to_string())?;
    world.browser_context = Some(context.clone());
    world.browser = Some(browser);
    world.playwright = Some(playwright);
    Ok(context)
}

async fn open_named_tab(
    world: &mut ScenarioWorld,
    tab_name: &str,
    url: &str,
) -> Result<(), String> {
    let context = ensure_browser_context(world).await?;
    let page = context
        .new_page()
        .await
        .map_err(|error| error.to_string())?;
    page.set_default_timeout(10_000.0).await;
    web_console_connections::record_console_connections(
        &page,
        web_console_connections::InitialSession::Deliver,
    )
    .await
    .map_err(|error| error.to_string())?;
    world
        .browser_tabs
        .insert(tab_name.to_string(), page.clone());
    world.browser_page = Some(page.clone());
    web_console_page::load_console(world, &page, url).await
}

fn node_console_url_for(
    world: &ScenarioWorld,
    node: &str,
    credentials: Option<(&str, &str)>,
) -> Result<String, String> {
    let base = world
        .cluster()
        .web_console_url(node)
        .map_err(|error| error.to_string())?;
    let mut address = url::Url::parse(&base).map_err(|error| error.to_string())?;
    address.set_query(None);
    if let Some((user, password)) = credentials {
        let token = base64::engine::general_purpose::STANDARD.encode(format!("{user}:{password}"));
        address.query_pairs_mut().append_pair("auth", &token);
    }
    Ok(address.to_string())
}

#[when(
    expr = "web console tab {string} is opened on node {string} as user {string} with password \
            {string}"
)]
async fn open_tab_on_node_as_user(
    world: &mut ScenarioWorld,
    tab_name: String,
    node: String,
    user: String,
    password: String,
) {
    let node = expand_placeholders(world, &node);
    let user = expand_placeholders(world, &user);
    let password = expand_placeholders(world, &password);
    let url = node_console_url_for(world, &node, Some((&user, &password)))
        .expect("cluster node must provide a web console URL");
    open_named_tab(world, &tab_name, &url)
        .await
        .expect("named web console tab must open");
}

#[when(
    expr = "web console tab {string} is opened on the leader node as user {string} with password \
            {string}"
)]
async fn open_tab_on_leader_as_user(
    world: &mut ScenarioWorld,
    tab_name: String,
    user: String,
    password: String,
) {
    let leader = current_leader_node(world).await;
    open_tab_on_node_as_user(world, tab_name, leader, user, password).await;
}

#[when(expr = "web console tab {string} is opened on node {string} without credentials")]
async fn open_tab_on_node_without_credentials(
    world: &mut ScenarioWorld,
    tab_name: String,
    node: String,
) {
    let node = expand_placeholders(world, &node);
    let url = node_console_url_for(world, &node, None)
        .expect("cluster node must provide a web console URL");
    open_named_tab(world, &tab_name, &url)
        .await
        .expect("unauthenticated web console tab must open");
}

#[when(expr = "web console tab {string} is opened on the leader node without credentials")]
async fn open_tab_on_leader_without_credentials(world: &mut ScenarioWorld, tab_name: String) {
    let leader = current_leader_node(world).await;
    open_tab_on_node_without_credentials(world, tab_name, leader).await;
}

#[when(expr = "web console tab {string} is selected")]
async fn select_named_tab(world: &mut ScenarioWorld, tab_name: String) {
    let page = world
        .browser_tabs
        .get(&tab_name)
        .cloned()
        .unwrap_or_else(|| panic!("no web console tab named '{tab_name}' is open"));
    page.bring_to_front()
        .await
        .expect("selected tab must come to front");
    world.browser_page = Some(page);
}

#[then(expr = "selector {string} saves its text as placeholder {string}")]
async fn save_selector_text_as_placeholder(
    world: &mut ScenarioWorld,
    selector: String,
    placeholder: String,
) {
    let selector = expand_placeholders(world, &selector);
    let page = world
        .browser_page
        .as_ref()
        .verified("a browser tab is active before reading a selector");
    let deadline = nervix_primitives::time::Instant::now() + WEB_CONSOLE_ASSERTION_TIMEOUT;
    loop {
        nervix_primitives::task::consume_budget().await;
        if let Ok(text) = page.locator(&selector).inner_text().await {
            let trimmed = text.trim();
            if !trimmed.is_empty() {
                world.placeholders.insert(placeholder, trimmed.to_string());
                return;
            }
        }
        assert!(
            nervix_primitives::time::Instant::now() < deadline,
            "selector '{selector}' did not render non-empty text within \
             {WEB_CONSOLE_ASSERTION_TIMEOUT:?}"
        );
        nervix_primitives::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

#[then(expr = "the active tab keeps secret marker {string} out of page text, URL, and storage")]
async fn active_tab_keeps_secret_out_of_page_url_and_storage(
    world: &mut ScenarioWorld,
    secret_marker: String,
) {
    let page = world
        .browser_page
        .as_ref()
        .verified("a browser tab is active before checking secret privacy");
    let url = page.url();
    assert!(
        !url.contains(&secret_marker),
        "secret marker leaked in page URL"
    );
    let body_text: String = page
        .evaluate::<String>("() => document.body ? document.body.innerText : ''", ())
        .await
        .expect("document body text must be readable");
    assert!(
        !body_text.contains(&secret_marker),
        "secret marker leaked in rendered page text"
    );
    let session_dump: String = page
        .evaluate::<String>(
            "() => JSON.stringify(Object.entries(window.sessionStorage))",
            (),
        )
        .await
        .expect("sessionStorage must be readable");
    assert!(
        !session_dump.contains(&secret_marker),
        "secret marker leaked in sessionStorage"
    );
    let local_dump: String = page
        .evaluate::<String>(
            "() => JSON.stringify(Object.entries(window.localStorage))",
            (),
        )
        .await
        .expect("localStorage must be readable");
    assert!(
        !local_dump.contains(&secret_marker),
        "secret marker leaked in localStorage"
    );
}

#[then(expr = "selector {string} fits within the viewport width")]
async fn selector_fits_within_viewport_width(world: &mut ScenarioWorld, selector: String) {
    let selector = expand_placeholders(world, &selector);
    let page = world
        .browser_page
        .as_ref()
        .verified("a browser tab is active before checking viewport fit");
    let overflow: bool = page
        .evaluate::<bool>(
            "(sel) => { const el = document.querySelector(sel); if (!el) return true; const rect \
             = el.getBoundingClientRect(); return rect.width <= 0 || rect.left < -1 || rect.right \
             > window.innerWidth + 1; }",
            selector.clone(),
        )
        .await
        .expect("viewport fit probe must run");
    assert!(
        !overflow,
        "selector '{selector}' overflowed or disappeared outside the browser viewport width"
    );
}

#[then(expr = "a sanitized screenshot of {string} is saved to {string}")]
async fn save_sanitized_screenshot(
    world: &mut ScenarioWorld,
    selector: String,
    relative_path: String,
) {
    let selector = expand_placeholders(world, &selector);
    let relative_path = expand_placeholders(world, &relative_path);
    let page = world
        .browser_page
        .as_ref()
        .verified("a browser tab is active before capturing a screenshot");
    let output_path =
        std::path::PathBuf::from("target/users-panel-screenshots").join(relative_path);
    if let Some(parent) = output_path.parent() {
        std::fs::create_dir_all(parent).expect("screenshot directory must be creatable");
    }
    let png = if selector == "page" {
        page.screenshot(None)
            .await
            .expect("page screenshot must succeed")
    } else {
        page.locator(&selector)
            .screenshot(None)
            .await
            .expect("element screenshot must succeed")
    };
    std::fs::write(&output_path, png).expect("screenshot bytes must be written");
}

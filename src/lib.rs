//! Explicit, immutable context shared by request handlers and their I/O calls.

use std::{any::Any, fmt, sync::Arc};

pub use uuid::Uuid as ContextId;

#[cfg(feature = "tokio")]
tokio::task_local! {
    static ACTIVE: Context;
}

/// Carries request identity, task identity, and in-process typed values.
///
/// Clone a context to keep the same logical task. Use [Self::child_task] when
/// spawning a separate task that belongs to the same request.
#[derive(Clone, Default)]
pub struct Context {
    request_id: Option<ContextId>,
    task_id: Option<ContextId>,
    values: Option<Arc<Value>>,
}

/// Construct a dependency for one request from a shared service and its context.
///
/// Implement this on a request handle to borrow a service and its context.
/// Cloneable dependencies can be injected by value through the blanket implementation.
pub trait ContextBinding<'a, Dependency: ?Sized>: Sized {
    fn bind(dependency: &'a Dependency, context: &'a Context) -> Self;
}

impl<T: Clone> ContextBinding<'_, T> for T {
    fn bind(dependency: &T, _context: &Context) -> Self {
        dependency.clone()
    }
}

struct Value {
    value: Box<dyn Any + Send + Sync>,
    previous: Option<Arc<Value>>,
}

impl Context {
    /// Borrow the active context at an I/O boundary, when one was scoped.
    #[cfg(feature = "tokio")]
    pub fn with_current<T>(f: impl FnOnce(&Self) -> T) -> Option<T> {
        ACTIVE.try_with(f).ok()
    }

    /// Capture an active context for an explicit argument, or use an empty one.
    #[inline]
    pub fn current() -> Self {
        #[cfg(feature = "tokio")]
        return Self::with_current(Clone::clone).unwrap_or_default();
        #[cfg(not(feature = "tokio"))]
        Self::default()
    }

    /// Make this context available only while the supplied future is polled.
    #[cfg(feature = "tokio")]
    pub async fn scope<T>(&self, future: impl std::future::Future<Output = T>) -> T {
        ACTIVE.scope(self.clone(), future).await
    }

    /// Start a request and assign its root task a fresh identity.
    pub fn request() -> Self {
        Self::for_request(ContextId::new_v4())
    }

    /// Start a request with an identity supplied by the caller.
    pub fn for_request(request_id: ContextId) -> Self {
        Self {
            request_id: Some(request_id),
            ..Self::process()
        }
    }

    /// Start a process task outside an inbound request.
    pub fn process() -> Self {
        Self {
            task_id: Some(ContextId::new_v4()),
            ..Self::default()
        }
    }

    pub fn request_id(&self) -> Option<ContextId> {
        self.request_id
    }

    pub fn task_id(&self) -> Option<ContextId> {
        self.task_id
    }

    /// Inherit the request and its typed values in a fresh logical task.
    pub fn child_task(&self) -> Self {
        Self {
            task_id: Some(ContextId::new_v4()),
            ..self.clone()
        }
    }

    /// Derive a context with a typed value. A new value of the same type
    /// shadows the prior value in the derived context.
    #[must_use]
    pub fn with_value<T: Send + Sync + 'static>(&self, value: T) -> Self {
        Self {
            values: Some(Arc::new(Value {
                value: Box::new(value),
                previous: self.values.clone(),
            })),
            ..self.clone()
        }
    }

    /// Borrow the nearest value of this type in the context.
    pub fn get<T: Send + Sync + 'static>(&self) -> Option<&T> {
        let mut current = self.values.as_deref();
        while let Some(entry) = current {
            if let Some(value) = entry.value.downcast_ref() {
                return Some(value);
            }
            current = entry.previous.as_deref();
        }
        None
    }
}

impl fmt::Debug for Context {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Context")
            .field("request_id", &self.request_id)
            .field("task_id", &self.task_id)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "tokio")]
    #[test]
    fn current_is_restored_after_each_scope() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(async {
            let parent = Context::request();
            let child = parent.child_task();
            assert!(Context::current().task_id().is_none());
            parent
                .scope(async {
                    assert_eq!(Context::current().task_id(), parent.task_id());
                    child
                        .scope(async {
                            assert_eq!(Context::current().task_id(), child.task_id());
                        })
                        .await;
                    assert_eq!(Context::current().task_id(), parent.task_id());
                })
                .await;
            assert!(Context::current().task_id().is_none());
        });
    }

    #[test]
    fn scopes_distinguish_empty_request_and_process_contexts() {
        let empty = Context::default();
        let process = Context::process();
        let request_id = ContextId::new_v4();
        let request = Context::for_request(request_id);
        assert_eq!((empty.request_id(), empty.task_id()), (None, None));
        assert_eq!(process.request_id(), None);
        assert!(process.task_id().is_some());
        assert_eq!(request.request_id(), Some(request_id));
        assert!(request.task_id().is_some());
    }

    #[test]
    fn a_child_gets_its_own_task_and_keeps_parent_values() {
        let parent = Context::request().with_value("alice");
        let same_task = parent.clone();
        let child = parent.child_task().with_value(7_u32);
        assert_eq!(same_task.task_id(), parent.task_id());
        assert_ne!(child.task_id(), parent.task_id());
        assert_eq!(child.request_id(), parent.request_id());
        assert_eq!(child.get::<&str>(), Some(&"alice"));
        assert_eq!(child.get::<u32>(), Some(&7));
        assert_eq!(parent.get::<u32>(), None);
    }

    #[test]
    fn deriving_a_context_shadows_values_without_mutating_the_parent() {
        let before_auth = Context::request().with_value("anonymous");
        let authenticated = before_auth.with_value("alice");
        assert_eq!(before_auth.get::<&str>(), Some(&"anonymous"));
        assert_eq!(authenticated.get::<&str>(), Some(&"alice"));
        assert_eq!(authenticated.task_id(), before_auth.task_id());
        assert!(!format!("{authenticated:?}").contains("alice"));
    }
}

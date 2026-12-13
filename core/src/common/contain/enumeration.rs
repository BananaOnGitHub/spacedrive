//! # Strict directory iteration
//!
//! Enumeration holds native handles and reads one name at a time. Unsupported
//! platforms fail closed rather than replacing containment with path checks.

#[cfg(not(target_os = "linux"))]
use std::ffi::OsString;
use std::{io, path::Path};

use super::Stat;

/// An observed object's mount-qualified identity and change indicators.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Binding {
	pub mount: u64,
	pub device: (u32, u32),
	pub inode: u64,
	pub modified: (i64, u32),
	pub changed: (i64, u32),
}

impl Binding {
	pub fn same_object(&self, other: &Self) -> bool {
		self.mount == other.mount && self.device == other.device && self.inode == other.inode
	}
}

pub struct Observed {
	pub stat: Stat,
	pub binding: Binding,
}

#[cfg(target_os = "linux")]
pub use linux::DirectoryIterator;

#[cfg(not(target_os = "linux"))]
pub struct DirectoryIterator;

#[cfg(not(target_os = "linux"))]
impl DirectoryIterator {
	pub fn open(_: &Path, _: &Path) -> io::Result<Self> {
		Err(io::Error::from(io::ErrorKind::Unsupported))
	}
	pub fn next_name(&mut self) -> io::Result<Option<OsString>> {
		Err(io::Error::from(io::ErrorKind::Unsupported))
	}
	pub fn stat(&self, _: &std::ffi::OsStr) -> io::Result<Observed> {
		Err(io::Error::from(io::ErrorKind::Unsupported))
	}
	pub fn binding(&self) -> &Binding {
		unreachable!("strict enumeration is unavailable on this platform")
	}
	pub fn validate(&self, _: &Path, _: &Path) -> io::Result<()> {
		Err(io::Error::from(io::ErrorKind::Unsupported))
	}
}

#[cfg(target_os = "linux")]
mod linux {
	use std::{
		ffi::{CStr, CString, OsStr, OsString},
		fs::{File, OpenOptions},
		io,
		os::{
			fd::{AsRawFd, FromRawFd, OwnedFd},
			unix::{ffi::OsStrExt, fs::OpenOptionsExt},
		},
		path::Path,
	};

	use super::{Binding, Observed};

	pub struct DirectoryIterator {
		root: OwnedFd,
		directory: OwnedFd,
		stream: *mut libc::DIR,
		root_binding: Binding,
		binding: Binding,
	}

	// The stream is exclusively owned and moved into one blocking worker at a time.
	unsafe impl Send for DirectoryIterator {}

	fn unsupported() -> io::Error {
		io::Error::from(io::ErrorKind::Unsupported)
	}

	fn changed() -> io::Error {
		io::Error::new(io::ErrorKind::InvalidData, "directory binding changed")
	}

	fn open_root_directory(root: &Path) -> io::Result<OwnedFd> {
		OpenOptions::new()
			.read(true)
			.custom_flags(libc::O_DIRECTORY | libc::O_CLOEXEC | libc::O_NONBLOCK)
			.open(root)
			.map(Into::into)
	}

	fn open_relative(root: &OwnedFd, relative: &Path) -> io::Result<OwnedFd> {
		let path = CString::new(if relative.as_os_str().is_empty() {
			b".".as_slice()
		} else {
			relative.as_os_str().as_bytes()
		})
		.map_err(|_| super::super::invalid("NUL in path"))?;
		let mut how: libc::open_how = unsafe { std::mem::zeroed() };
		how.flags = (libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC) as u64;
		how.resolve = libc::RESOLVE_BENEATH
			| libc::RESOLVE_NO_SYMLINKS
			| libc::RESOLVE_NO_MAGICLINKS
			| libc::RESOLVE_NO_XDEV;
		let fd = unsafe {
			libc::syscall(
				libc::SYS_openat2,
				root.as_raw_fd(),
				path.as_ptr(),
				&how,
				std::mem::size_of::<libc::open_how>(),
			)
		};
		if fd < 0 {
			let err = io::Error::last_os_error();
			return Err(match err.raw_os_error() {
				Some(libc::ENOSYS) | Some(libc::EINVAL) => unsupported(),
				_ => err,
			});
		}
		Ok(unsafe { OwnedFd::from_raw_fd(fd as i32) })
	}

	fn binding(fd: &OwnedFd) -> io::Result<Binding> {
		let mut stat: libc::statx = unsafe { std::mem::zeroed() };
		let rc = unsafe {
			libc::statx(
				fd.as_raw_fd(),
				c"".as_ptr(),
				libc::AT_EMPTY_PATH | libc::AT_SYMLINK_NOFOLLOW,
				libc::STATX_BASIC_STATS | libc::STATX_MNT_ID,
				&mut stat,
			)
		};
		if rc != 0 {
			let err = io::Error::last_os_error();
			return Err(if err.raw_os_error() == Some(libc::ENOSYS) {
				unsupported()
			} else {
				err
			});
		}
		let required = libc::STATX_MNT_ID
			| libc::STATX_INO
			| libc::STATX_MTIME
			| libc::STATX_CTIME
			| libc::STATX_TYPE;
		if stat.stx_mask & required != required {
			return Err(unsupported());
		}
		Ok(Binding {
			mount: stat.stx_mnt_id,
			device: (stat.stx_dev_major, stat.stx_dev_minor),
			inode: stat.stx_ino,
			modified: (stat.stx_mtime.tv_sec, stat.stx_mtime.tv_nsec),
			changed: (stat.stx_ctime.tv_sec, stat.stx_ctime.tv_nsec),
		})
	}

	impl DirectoryIterator {
		pub fn open(root: &Path, relative: &Path) -> io::Result<Self> {
			if !relative.as_os_str().is_empty() {
				super::super::validate(relative)?;
			}
			let root = open_root_directory(root)?;
			let root_binding = binding(&root)?;
			let directory = open_relative(&root, relative)?;
			let current = binding(&directory)?;
			let fd = unsafe { libc::fcntl(directory.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 0) };
			if fd < 0 {
				return Err(io::Error::last_os_error());
			}
			let stream = unsafe { libc::fdopendir(fd) };
			if stream.is_null() {
				let error = io::Error::last_os_error();
				unsafe {
					libc::close(fd);
				}
				return Err(error);
			}
			Ok(Self {
				root,
				directory,
				stream,
				root_binding,
				binding: current,
			})
		}

		pub fn binding(&self) -> &Binding {
			&self.binding
		}

		pub fn next_name(&mut self) -> io::Result<Option<OsString>> {
			loop {
				unsafe {
					*libc::__errno_location() = 0;
				}
				let entry = unsafe { libc::readdir(self.stream) };
				if entry.is_null() {
					let error = unsafe { *libc::__errno_location() };
					return if error == 0 {
						Ok(None)
					} else {
						Err(io::Error::from_raw_os_error(error))
					};
				}
				let name = unsafe { CStr::from_ptr((*entry).d_name.as_ptr()) }.to_bytes();
				if name != b"." && name != b".." {
					return Ok(Some(OsStr::from_bytes(name).to_os_string()));
				}
			}
		}

		pub fn stat(&self, name: &OsStr) -> io::Result<Observed> {
			let raw = name.as_bytes();
			if matches!(raw, b"" | b"." | b"..") || raw.contains(&b'/') {
				return Err(super::super::invalid("not a single directory name"));
			}
			let name = CString::new(raw).map_err(|_| super::super::invalid("NUL in name"))?;
			let fd = unsafe {
				libc::openat(
					self.directory.as_raw_fd(),
					name.as_ptr(),
					libc::O_PATH | libc::O_NOFOLLOW | libc::O_CLOEXEC,
				)
			};
			if fd < 0 {
				return Err(io::Error::last_os_error());
			}
			let fd = unsafe { OwnedFd::from_raw_fd(fd) };
			let observed = binding(&fd)?;
			let file = File::from(fd);
			Ok(Observed {
				stat: super::super::Stat::from(&file.metadata()?),
				binding: observed,
			})
		}

		/// Reopens the namespace through the trusted root and compares held identities.
		pub fn validate(&self, root: &Path, relative: &Path) -> io::Result<()> {
			let now_root = open_root_directory(root)?;
			if !self.root_binding.same_object(&binding(&now_root)?)
				|| !self.root_binding.same_object(&binding(&self.root)?)
			{
				return Err(changed());
			}
			let now = open_relative(&now_root, relative)?;
			if binding(&now)? != self.binding || binding(&self.directory)? != self.binding {
				return Err(changed());
			}
			Ok(())
		}
	}

	impl Drop for DirectoryIterator {
		fn drop(&mut self) {
			unsafe {
				libc::closedir(self.stream);
			}
		}
	}
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
	use super::*;
	use std::{
		ffi::OsStr,
		os::unix::{ffi::OsStrExt, fs::symlink},
	};

	#[test]
	fn bounded_native_iteration_preserves_names_and_types() {
		let root = tempfile::tempdir().unwrap();
		std::fs::create_dir(root.path().join("empty")).unwrap();
		std::fs::write(root.path().join(".雪"), []).unwrap();
		let raw = OsStr::from_bytes(b"invalid-\xff");
		std::fs::write(root.path().join(raw), []).unwrap();
		for n in 0..1024 {
			std::fs::write(root.path().join(format!("f{n:04}")), []).unwrap();
		}
		let mut iterator =
			super::super::Directory::strict_iterator(root.path(), Path::new("")).unwrap();
		let mut count = 0;
		let mut invalid = false;
		while let Some(name) = iterator.next_name().unwrap() {
			invalid |= name.to_str().is_none();
			let observed = iterator.stat(&name).unwrap();
			if name == "empty" {
				assert_eq!(observed.stat.kind, super::super::Kind::Dir);
			}
			if name == ".雪" {
				assert_eq!(observed.stat.len, 0);
			}
			count += 1;
		}
		assert_eq!(count, 1027);
		assert!(invalid);
		assert!(iterator.next_name().unwrap().is_none());
		let mut empty = DirectoryIterator::open(root.path(), Path::new("empty")).unwrap();
		assert!(empty.next_name().unwrap().is_none());
		assert!(DirectoryIterator::open(root.path(), Path::new("missing")).is_err());
		assert_eq!(
			DirectoryIterator::open(root.path(), Path::new(".雪"))
				.err()
				.unwrap()
				.kind(),
			io::ErrorKind::NotADirectory
		);
	}

	#[test]
	fn symlinks_replacement_and_parent_swaps_are_refused() {
		let root = tempfile::tempdir().unwrap();
		let outside = tempfile::tempdir().unwrap();
		std::fs::create_dir(root.path().join("a")).unwrap();
		std::fs::create_dir(root.path().join("a/b")).unwrap();
		symlink(outside.path(), root.path().join("escape")).unwrap();
		symlink("a", root.path().join("inside")).unwrap();
		assert!(DirectoryIterator::open(root.path(), Path::new("escape")).is_err());
		assert!(DirectoryIterator::open(root.path(), Path::new("inside/b")).is_err());
		let iterator = DirectoryIterator::open(root.path(), Path::new("a/b")).unwrap();
		std::fs::rename(root.path().join("a"), root.path().join("old")).unwrap();
		symlink(outside.path(), root.path().join("a")).unwrap();
		assert!(iterator.validate(root.path(), Path::new("a/b")).is_err());
		let iterator = DirectoryIterator::open(root.path(), Path::new("old/b")).unwrap();
		std::fs::rename(root.path().join("old/b"), root.path().join("moved")).unwrap();
		std::fs::create_dir(root.path().join("old/b")).unwrap();
		assert!(iterator.validate(root.path(), Path::new("old/b")).is_err());
	}

	#[test]
	fn kernel_mount_identity_detects_proc_boundary_without_privileges() {
		let iterator = DirectoryIterator::open(Path::new("/"), Path::new("")).unwrap();
		let proc = iterator.stat(OsStr::new("proc")).unwrap();
		assert_ne!(proc.binding.mount, iterator.binding().mount);
		assert!(DirectoryIterator::open(Path::new("/"), Path::new("proc")).is_err());
	}
}

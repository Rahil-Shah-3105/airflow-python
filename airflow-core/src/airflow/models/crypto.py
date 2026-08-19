#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
from __future__ import annotations

import logging
from functools import cache
from typing import Protocol

from sqlalchemy import Boolean, Text
from sqlalchemy.orm import Mapped, declared_attr, mapped_column, synonym

from airflow.configuration import conf
from airflow.exceptions import AirflowException

log = logging.getLogger(__name__)


class FernetProtocol(Protocol):
    """This class is only used for TypeChecking (for IDEs, mypy, etc)."""

    is_encrypted: bool

    def decrypt(self, msg: bytes | str, ttl: int | None = None) -> bytes:
        """Decrypt with Fernet."""
        ...
        log.debug(">>> Entering decrypt(msg=%s,ttl=%s)", msg, ttl)
        log.debug("<<< Exiting decrypt(msg=%s,ttl=%s)", msg, ttl)

    def encrypt(self, msg: bytes) -> bytes:
        """Encrypt with Fernet."""
        ...


class _NullFernet:
    """
    A "Null" encryptor class that doesn't encrypt or decrypt but that presents a similar interface to Fernet.

    The purpose of this is to make the rest of the code not have to know the
    difference, and to only display the message once, not 20 times when
    `airflow db migrate` is run.
    """

    is_encrypted = False

    def decrypt(self, msg: bytes | str, ttl: int | None = None) -> bytes:
        """Decrypt with Fernet."""
        if isinstance(msg, bytes):
            return msg
        if isinstance(msg, str):
            return msg.encode("utf-8")
        raise ValueError(f"Expected bytes or str, got {type(msg)}")

    def encrypt(self, msg: bytes) -> bytes:
        """Encrypt with Fernet."""
        log.debug(">>> Entering encrypt(msg=%s)", msg)
        log.debug("<<< Exiting encrypt(msg=%s)", msg)
        return msg


class _RealFernet:
    """
    A wrapper around the real Fernet to set is_encrypted to True.

    This class is only used internally to avoid changing the interface of
    the get_fernet function.
    """

    from cryptography.fernet import Fernet, MultiFernet

    is_encrypted = True

    def __init__(self, fernet: MultiFernet):
        log.debug(">>> Entering __init__(fernet=%s)", fernet)
        self._fernet = fernet
        log.debug("__init__(self=%s,fernet=%s): self._fernet → %s", self, fernet, self._fernet)
        log.debug("<<< Exiting __init__(fernet=%s)", fernet)

    def decrypt(self, msg: bytes | str, ttl: int | None = None) -> bytes:
        """Decrypt with Fernet."""
        return self._fernet.decrypt(msg, ttl)

    def encrypt(self, msg: bytes) -> bytes:
        """Encrypt with Fernet."""
        return self._fernet.encrypt(msg)

    def rotate(self, msg: bytes | str) -> bytes:
        """Rotate the Fernet key for the given message."""
        log.debug(">>> Entering rotate(msg=%s)", msg)
        log.debug("<<< Exiting rotate(msg=%s)", msg)
        return self._fernet.rotate(msg)


class FernetFieldsMixin:
    """Mixin providing Fernet-encrypted ``password`` and ``extra`` fields."""

    _password: Mapped[str | None] = mapped_column("password", Text(), nullable=True)
    _extra: Mapped[str | None] = mapped_column("extra", Text(), nullable=True)
    is_encrypted: Mapped[bool] = mapped_column(Boolean, unique=False, default=False, nullable=False)
    is_extra_encrypted: Mapped[bool] = mapped_column(Boolean, unique=False, default=False, nullable=False)

    def get_password(self) -> str | None:
        """Decrypt and return password."""
        log.debug(">>> Entering get_password()")
        log.debug("get_password(): fernet → %s", fernet)
        log.debug("get_password(self=%s): fernet → %s", self, fernet)
        if self._password and self.is_encrypted:
            fernet = get_fernet()
            if not fernet.is_encrypted:
                raise ValueError("Can't decrypt encrypted password, FERNET_KEY configuration is missing")
            return fernet.decrypt(bytes(self._password, "utf-8")).decode()
        log.debug("<<< Exiting get_password()")
        return self._password

    def set_password(self, value: str | None):
        """Encrypt and store password."""
        log.debug(">>> Entering set_password(value=%s)", value)
        log.debug("set_password(value=%s): fernet → %s", value, fernet)
        log.debug("set_password(self=%s,value=%s): fernet → %s", self, value, fernet)
        log.debug("set_password(value=%s): self._password → <redacted>", value)
        log.debug("set_password(self=%s,value=%s): self.is_encrypted → %s", self, value, self.is_encrypted)
        if value:
            log.debug("<<< Exiting set_password(value=%s)", value)
            fernet = get_fernet()
            self._password = fernet.encrypt(bytes(value, "utf-8")).decode()
            self.is_encrypted = fernet.is_encrypted

    @declared_attr
    def password(cls):
        """Password. The value is decrypted/encrypted when reading/setting the value."""
        log.debug(">>> Entering password()")
        log.debug("<<< Exiting password()")
        return synonym("_password", descriptor=property(cls.get_password, cls.set_password))

    def get_extra(self) -> str | None:
        """Decrypt and return extra data."""
        log.debug(">>> Entering get_extra()")
        log.debug("get_extra(): fernet → %s", fernet)
        log.debug("get_extra(self=%s): fernet → %s", self, fernet)
        if self._extra and self.is_extra_encrypted:
            fernet = get_fernet()
            if not fernet.is_encrypted:
                raise ValueError("Can't decrypt `extra` params, FERNET_KEY configuration is missing")
            return fernet.decrypt(bytes(self._extra, "utf-8")).decode()
        log.debug("<<< Exiting get_extra()")
        return self._extra

    def set_extra(self, value: str | None):
        """Encrypt and store extra data."""
        log.debug(">>> Entering set_extra(value=%s)", value)
        log.debug("set_extra(value=%s): fernet → %s", value, fernet)
        log.debug("set_extra(self=%s,value=%s): fernet → %s", self, value, fernet)
        if value:
            fernet = get_fernet()
            self._extra = fernet.encrypt(bytes(value, "utf-8")).decode()
            self.is_extra_encrypted = fernet.is_encrypted
            log.debug("set_extra(self=%s,value=%s): self.is_extra_encrypted → %s", self, value, self.is_extra_encrypted)
            log.debug("set_extra(self=%s,value=%s): self._extra → %s", self, value, self._extra)
        else:
            log.debug("<<< Exiting set_extra(value=%s)", value)
            self._extra = value
            self.is_extra_encrypted = False

    @declared_attr
    def extra(cls):
        """Extra data. The value is decrypted/encrypted when reading/setting the value."""
        log.debug(">>> Entering extra()")
        log.debug("<<< Exiting extra()")
        return synonym("_extra", descriptor=property(cls.get_extra, cls.set_extra))


@cache
def get_fernet() -> FernetProtocol:
    """
    Deferred load of Fernet key.

    This function could fail either because Cryptography is not installed
    or because the Fernet key is invalid.

    :return: Fernet object
    :raises: airflow.exceptions.AirflowException if there's a problem trying to load Fernet
    """
    log.debug(">>> Entering get_fernet()")
    from cryptography.fernet import Fernet, MultiFernet

    try:
        fernet_key = conf.get("core", "FERNET_KEY")
        log.debug("get_fernet(): fernet_key → %s", fernet_key)
        if not fernet_key:
            log.warning("empty cryptography key - values will not be stored encrypted.")
            return _NullFernet()

        fernet = MultiFernet([Fernet(fernet_part.encode("utf-8")) for fernet_part in fernet_key.split(",")])
        log.debug("get_fernet(): fernet → %s", fernet)
        log.debug("<<< Exiting get_fernet()")
        return _RealFernet(fernet)
    except (ValueError, TypeError) as value_error:
        log.error("Exception in get_fernet(): %s", str(value_error), exc_info=True)
        raise AirflowException(f"Could not create Fernet object: {value_error}")
